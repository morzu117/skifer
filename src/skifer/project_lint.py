"""Static, offline linting for a Skifer authoring project."""

from __future__ import annotations

import ast
from collections import Counter
from dataclasses import dataclass, field
from dataclasses import replace
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Literal

import yaml

from skifer.core.authoring_policy import check_authoring_details as check_authoring
from skifer.core.rule_policy import analyze_rule_file
from skifer.core.schema_loader import load_schema
from skifer.project_init import MANIFEST


Severity = Literal["error", "warning", "info"]

_IGNORED_DIRECTORIES = frozenset(
    {
        ".git",
        ".venv",
        "spark-warehouse",
        ".spark-warehouse",
        "metastore_db",
        "__pycache__",
        "generated_sql",
        ".drafts",
        "node_modules",
    }
)
_YAML_SUFFIXES = frozenset({".yaml", ".yml"})
_PLACEHOLDER_RE = re.compile(r"\{\{\s*(\w+)\s*\}\}")
_PIPELINE_KEY_RE = re.compile(r"(?m)^\s*(?:tables|partials)\s*:")
_PROVIDER_RE = re.compile(r"^\s*(?:export\s+)?SKIFER_PROVIDER\s*=\s*(.*)$")
_DATABRICKS_HEADER = "# Databricks notebook source"
_DATABRICKS_SEPARATOR = "# COMMAND ----------"


_SQL_COMMENT = re.compile(r"--[^\r\n]*|/\*.*?\*/", re.DOTALL)
_SQL_STATEMENT = re.compile(
    r"""(?:
        SELECT\b(?=\s)(?:.+?\bFROM\b|\s+[+-]?\d+(?:\.\d+)?(?:\s*;)?\s*$)
        | WITH\s+(?:RECURSIVE\s+)?\w+\s+AS\s*\(
        | (?:INSERT|MERGE)\s+INTO\s+
        | UPDATE\s+\S+\s+SET\s+
        | DELETE\s+FROM\s+
        | CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?
          (?:TABLE|VIEW|SCHEMA|DATABASE|INDEX)\s+
        | (?:DROP|ALTER)\s+(?:TABLE|VIEW|SCHEMA|DATABASE|INDEX)\s+
        | TRUNCATE\s+TABLE\s+
    )""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

_SQL_CLUE = re.compile(
    r"[*=;(]|\b[A-Za-z_]\w*\s*,\s*[A-Za-z_]\w*|\b[A-Za-z_]\w*\.[A-Za-z_]\w*"
    r"|\b(?:WHERE|JOIN|GROUP\s+BY|VALUES|SET|INTO)\b"
)


@dataclass(frozen=True)
class LintDiagnostic:
    """One stable, user-facing project lint diagnostic."""

    code: str
    severity: Severity
    file: str
    location: str
    message: str
    remedy: str
    _line: int = field(default=0, repr=False, compare=False)

    def to_dict(self) -> dict[str, str]:
        return {
            "code": self.code,
            "severity": self.severity,
            "file": self.file,
            "location": self.location,
            "message": self.message,
            "remedy": self.remedy,
        }


@dataclass(frozen=True)
class LintReport:
    """Complete lint result for one project root."""

    root: Path
    diagnostics: tuple[LintDiagnostic, ...]

    @property
    def summary(self) -> dict[str, int]:
        counts = Counter(diagnostic.severity for diagnostic in self.diagnostics)
        return {
            "error": counts["error"],
            "warning": counts["warning"],
            "info": counts["info"],
        }

    @property
    def exit_code(self) -> int:
        return 1 if self.summary["error"] else 0

    def to_dict(self) -> dict[str, object]:
        return {
            "root": str(self.root),
            "diagnostics": [diagnostic.to_dict() for diagnostic in self.diagnostics],
            "summary": self.summary,
        }


class LintConfigurationError(ValueError):
    """The selected path cannot be used as a Skifer project root."""


def find_project_root(start: Path | None = None) -> Path:
    """Return the first parent containing ``config.yaml``."""

    current = (start or Path.cwd()).resolve()
    for candidate in (current, *current.parents):
        if (candidate / "config.yaml").is_file():
            return candidate
    raise LintConfigurationError(
        f"No config.yaml found from '{current}' or any parent directory."
    )


def lint_project(root: Path) -> LintReport:
    """Read and lint a project without importing or running its code."""

    project_root = _usable_root(root)
    files = _project_files(project_root)
    yaml_documents = _read_yaml_documents(files)
    lint_params = {
        name: f"__lint_{name}__"
        for path, (_document, source) in yaml_documents.items()
        if path.name != "config.yaml"
        for name in _PLACEHOLDER_RE.findall(source)
    }
    semantic_files = _semantic_files(yaml_documents)
    referenced_partials = _referenced_partial_files(project_root, yaml_documents)
    diagnostics: list[LintDiagnostic] = []

    for path in files:
        if path.suffix.lower() not in _YAML_SUFFIXES or path.name == "config.yaml":
            continue
        document, source = yaml_documents.get(path, (None, ""))
        if path in semantic_files or (isinstance(document, dict) and "models" in document):
            continue
        is_pipeline = isinstance(document, dict) and bool(
            {"tables", "partials"} & set(document)
        )
        if not is_pipeline and not _PIPELINE_KEY_RE.search(source):
            continue
        if path in referenced_partials:
            continue
        diagnostics.extend(_lint_pipeline(path, project_root, lint_params))

    for path in files:
        suffix = path.suffix.lower()
        if suffix == ".py":
            diagnostics.extend(_lint_python_file(path, project_root))
        elif suffix == ".ipynb":
            diagnostics.extend(_lint_notebook(path, project_root))

    config, _ = yaml_documents.get(project_root / "config.yaml", (None, ""))
    if _script_sql_waived(config):
        diagnostics = [
            replace(item, severity="warning") if item.code == "script.raw_sql" else item
            for item in diagnostics
        ]
    diagnostics.extend(_lint_removed_providers(project_root, config))
    diagnostics.extend(_lint_tracked_files(project_root))
    unique = {
        (
            diagnostic.code,
            diagnostic.severity,
            diagnostic.file,
            diagnostic.location,
            diagnostic.message,
            diagnostic.remedy,
        ): diagnostic
        for diagnostic in diagnostics
    }
    ordered = tuple(
        sorted(
            unique.values(),
            key=lambda item: (item.file, item._line, item.location, item.code),
        )
    )
    return LintReport(project_root, ordered)


def _script_sql_waived(config: object) -> bool:
    if not isinstance(config, dict):
        return False
    environments = config.get("environments")
    if not isinstance(environments, dict) or not environments:
        return False
    return all(
        isinstance(settings, dict) and settings.get("allow_raw_sql") is True
        for settings in environments.values()
    )


def _lint_removed_providers(root: Path, config: object) -> list[LintDiagnostic]:
    if not isinstance(config, dict):
        return []
    try:
        manifest = json.loads((root / MANIFEST).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return []
    expected = manifest.get("providers") if isinstance(manifest, dict) else None
    if not isinstance(expected, list):
        return []
    declared = config.get("providers")
    if not isinstance(declared, dict):
        declared = {}
    return [
        LintDiagnostic(
            "config.provider_removed", "warning", "config.yaml", f"providers.{key}",
            f"Provider '{key}' installed by skifer init is missing.",
            f"Restore '{key}' in config.yaml or run skifer init --update, "
            "which reports a conflict if config.yaml has been modified.",
        )
        for key in expected if isinstance(key, str) and key not in declared
    ]


def format_text_report(report: LintReport) -> str:
    """Render one deterministic text line per diagnostic and a final summary."""

    lines = []
    for diagnostic in report.diagnostics:
        lines.append(
            f"{diagnostic.severity.upper():7} {diagnostic.code} "
            f"{diagnostic.file}:{diagnostic.location} — {diagnostic.message} "
            f"Remedy: {diagnostic.remedy}"
        )
    summary = report.summary
    lines.append(
        f"Summary: {summary['error']} error(s), {summary['warning']} warning(s), "
        f"{summary['info']} info."
    )
    return "\n".join(lines)


def format_json_report(report: LintReport) -> str:
    """Render the stable public JSON object."""

    return json.dumps(report.to_dict(), ensure_ascii=False, indent=2)


def _usable_root(root: Path) -> Path:
    try:
        resolved = root.expanduser().resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise LintConfigurationError(f"Cannot read project root '{root}': {exc}") from None
    if not resolved.is_dir() or not os.access(resolved, os.R_OK | os.X_OK):
        raise LintConfigurationError(f"Cannot read project root '{resolved}'.")
    if not (resolved / "config.yaml").is_file():
        raise LintConfigurationError(
            f"Project root '{resolved}' does not contain config.yaml."
        )
    return resolved


def _project_files(root: Path) -> tuple[Path, ...]:
    paths: list[Path] = []
    for directory, names, filenames in os.walk(root):
        names[:] = sorted(name for name in names if name not in _IGNORED_DIRECTORIES)
        base = Path(directory)
        for filename in sorted(filenames):
            path = base / filename
            if path.suffix.lower() in _YAML_SUFFIXES | {".py", ".ipynb"}:
                paths.append(path)
    return tuple(paths)


def _read_yaml_documents(
    files: tuple[Path, ...],
) -> dict[Path, tuple[object, str]]:
    documents: dict[Path, tuple[object, str]] = {}
    for path in files:
        if path.suffix.lower() not in _YAML_SUFFIXES:
            continue
        try:
            source = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            documents[path] = (None, "")
            continue
        try:
            document = yaml.safe_load(source)
        except yaml.YAMLError:
            document = None
        documents[path] = (document, source)
    return documents


def _semantic_files(documents: dict[Path, tuple[object, str]]) -> set[Path]:
    semantic: set[Path] = set()
    for path, (document, _source) in documents.items():
        if isinstance(document, dict) and "models" in document:
            semantic.add(path)
        if path.name != "semantic_catalog.yaml" or not isinstance(document, dict):
            continue
        for model in document.get("models") or []:
            if isinstance(model, dict) and isinstance(model.get("file"), str):
                semantic.add((path.parent / model["file"]).resolve())
    return semantic


def _referenced_partial_files(
    root: Path, documents: dict[Path, tuple[object, str]]
) -> set[Path]:
    referenced: set[Path] = set()
    for path, (document, _source) in documents.items():
        if not isinstance(document, dict):
            continue
        for partial in document.get("partials") or []:
            if not isinstance(partial, dict) or not isinstance(partial.get("path"), str):
                continue
            candidate = (path.parent / partial["path"]).resolve()
            if _is_within(candidate, root):
                referenced.add(candidate)
    return referenced


def _lint_pipeline(
    path: Path, root: Path, lint_params: dict[str, str]
) -> list[LintDiagnostic]:
    relative = _relative(path, root)
    try:
        schema = load_schema(
            str(path),
            params=lint_params,
            allow_raw_sql=True,
            _warn_legacy=False,
        )
    except Exception as exc:
        return [
            LintDiagnostic(
                code="lint.invalid_pipeline",
                severity="error",
                file=relative,
                location="pipeline",
                message=f"Pipeline loading failed: {type(exc).__name__}: {exc}",
                remedy="Fix the pipeline so skifer validate can load it without execution.",
            )
        ]

    diagnostics = []
    try:
        issues = check_authoring(schema, source=path)
    except Exception as exc:
        return [
            LintDiagnostic(
                code="lint.invalid_pipeline",
                severity="error",
                file=relative,
                location="pipeline",
                message=f"Pipeline policy check failed: {type(exc).__name__}: {exc}",
                remedy="Fix the pipeline so skifer lint can inspect its authoring policy.",
            )
        ]
    for issue in issues:
        issue_source = Path(issue.file).resolve()
        issue_file = _relative(issue_source, root)
        location = issue.path
        if issue_source != path.resolve() and ":" in location:
            location = location.rsplit(":", 1)[-1]
        diagnostics.append(
            LintDiagnostic(
                code=issue.code,
                severity="error",
                file=issue_file,
                location=location or "pipeline",
                message=issue.message,
                remedy=issue.remedy,
            )
        )
    diagnostics.append(
        LintDiagnostic(
            code="lint.needs_destination",
            severity="info",
            file=relative,
            location="pipeline",
            message=(
                "Source-table existence, Delta sink format, and target capability "
                "cannot be checked without a destination."
            ),
            remedy="Run skifer capabilities for the selected destination (Plan 49.5).",
        )
    )
    return diagnostics


def _lint_python_file(path: Path, root: Path) -> list[LintDiagnostic]:
    relative = _relative(path, root)
    try:
        source = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        return [
            LintDiagnostic(
                code="rule.unverifiable",
                severity="error",
                file=relative,
                location="line 1",
                message=f"Python source is not inspectable: {type(exc).__name__}.",
                remedy="Make the source readable for static analysis.",
                _line=1,
            )
        ]

    try:
        verdicts = analyze_rule_file(path, project_root=root)
    except Exception as exc:
        verdicts = ()
        diagnostics = [
            LintDiagnostic(
                code="rule.unverifiable",
                severity="error",
                file=relative,
                location="line 1",
                message=f"Python analysis failed: {type(exc).__name__}: {exc}",
                remedy="Make the source statically inspectable without importing it.",
                _line=1,
            )
        ]
    else:
        diagnostics = _rule_diagnostics(verdicts, path, root)
    registered_functions = {verdict.function for verdict in verdicts}
    if source.startswith(_DATABRICKS_HEADER) or _DATABRICKS_SEPARATOR in source:
        diagnostics.extend(
            _lint_databricks_export(source, relative, registered_functions)
        )
    else:
        diagnostics.extend(
            _lint_python_source(
                source,
                relative,
                registered_functions=registered_functions,
            )
        )
    return diagnostics


def _rule_diagnostics(verdicts, default_path: Path, root: Path) -> list[LintDiagnostic]:
    diagnostics = []
    for verdict in verdicts:
        if verdict.verdict == "compliant":
            continue
        verdict_path = Path(verdict.file)
        if not verdict_path.is_absolute():
            verdict_path = default_path if verdict.file == str(default_path) else root / verdict_path
        remedy = (
            "Replace SQL strings and expression parsers with statically inspectable Column operations."
            if verdict.verdict == "rule.raw_sql"
            else "Make the registered rule and its project helpers statically inspectable."
        )
        diagnostics.append(
            LintDiagnostic(
                code=verdict.verdict,
                severity="error",
                file=_relative(verdict_path, root),
                location=f"line {verdict.line}",
                message=verdict.cause,
                remedy=remedy,
                _line=verdict.line,
            )
        )
    return diagnostics


def _lint_databricks_export(
    source: str, relative: str, registered_functions: set[str]
) -> list[LintDiagnostic]:
    diagnostics = []
    for cell_number, start_line, cell_source in _databricks_cells(source):
        sql_line = _magic_sql_line(cell_source)
        if sql_line is not None:
            line = start_line + sql_line - 1
            diagnostics.append(_sql_cell_diagnostic(relative, cell_number, line))
            continue
        diagnostics.extend(
            _lint_python_source(
                cell_source,
                relative,
                cell=cell_number,
                line_offset=start_line - 1,
                registered_functions=registered_functions,
            )
        )
    return diagnostics


def _databricks_cells(source: str) -> tuple[tuple[int, int, str], ...]:
    lines = source.splitlines(keepends=True)
    cells: list[tuple[int, int, str]] = []
    current: list[str] = []
    start_line = 1
    cell_number = 1
    for line_number, line in enumerate(lines, start=1):
        if line.strip() == _DATABRICKS_SEPARATOR:
            cells.append((cell_number, start_line, "".join(current)))
            current = []
            cell_number += 1
            start_line = line_number + 1
        else:
            current.append(line)
    cells.append((cell_number, start_line, "".join(current)))
    return tuple(cells)


def _magic_sql_line(source: str) -> int | None:
    for line_number, line in enumerate(source.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("# MAGIC"):
            magic = stripped[len("# MAGIC") :].strip()
            if magic.startswith(("%sql", "%%sql")):
                return line_number
            continue
        if stripped == _DATABRICKS_HEADER:
            continue
        break
    return None


def _lint_notebook(path: Path, root: Path) -> list[LintDiagnostic]:
    relative = _relative(path, root)
    try:
        notebook = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(notebook, dict):
            raise TypeError("notebook root must be a JSON object")
        cells = notebook.get("cells") or []
    except Exception as exc:
        return [
            LintDiagnostic(
                code="rule.unverifiable",
                severity="error",
                file=relative,
                location="cell 1, line 1",
                message=f"Notebook analysis failed: {type(exc).__name__}: {exc}",
                remedy="Make the notebook readable valid JSON for static analysis.",
                _line=1,
            )
        ]
    diagnostics = []
    code_cell_number = 0
    for cell in cells:
        if not isinstance(cell, dict) or cell.get("cell_type") != "code":
            continue
        code_cell_number += 1
        source_value = cell.get("source") or ""
        source = "".join(source_value) if isinstance(source_value, list) else str(source_value)
        sql_line = _notebook_sql_line(source)
        if sql_line is not None:
            diagnostics.append(_sql_cell_diagnostic(relative, code_cell_number, sql_line))
            continue
        diagnostics.extend(
            _lint_python_source(source, relative, cell=code_cell_number)
        )
    return diagnostics


def _notebook_sql_line(source: str) -> int | None:
    for line_number, line in enumerate(source.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        return line_number if stripped.startswith(("%sql", "%%sql")) else None
    return None


def _sql_cell_diagnostic(file: str, cell: int, line: int) -> LintDiagnostic:
    return LintDiagnostic(
        code="notebook.sql_cell",
        severity="error",
        file=file,
        location=f"cell {cell}, line {line}",
        message="A notebook SQL cell contains author-authored SQL.",
        remedy="Express the transformation in a Skifer pipeline or a Column rule.",
        _line=line,
    )


def _lint_python_source(
    source: str,
    file: str,
    *,
    cell: int | None = None,
    line_offset: int = 0,
    registered_functions: set[str] | None = None,
) -> list[LintDiagnostic]:
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return []
    spans = _registered_function_spans(tree, registered_functions or set())
    diagnostics = []
    ignored_literals = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if ast.get_docstring(node, clean=False) is not None:
                ignored_literals.add(node.body[0].value)
        elif isinstance(node, ast.JoinedStr):
            # Inspect the whole f-string, never its individual text fragments.
            ignored_literals.update(node.values)

    for node in ast.walk(tree):
        raw_message = None
        if isinstance(node, ast.Call):
            raw_kind = _raw_sql_call(node)
            if (
                isinstance(node.func, ast.Attribute)
                and node.func.attr in {"filter", "where"}
                and node.args
                and _string_template(node.args[0]) is not None
            ):
                raw_kind = f".{node.func.attr}(...)"
                ignored_literals.add(node.args[0])
            elif raw_kind:
                ignored_literals.update(node.args)
            if raw_kind:
                raw_message = f"{raw_kind} accepts author-authored SQL text."
        elif node not in ignored_literals and _statement_literal(node):
            raw_message = "String literal begins with a SQL statement."

        # A reported concatenation (or one consumed by a SQL call) owns its fragments.
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            if raw_message or node in ignored_literals:
                ignored_literals.update((node.left, node.right))

        if raw_message and not _inside_spans(node.lineno, spans):
            diagnostics.append(
                _python_diagnostic(
                    code="script.raw_sql",
                    severity="error",
                    file=file,
                    cell=cell,
                    line=node.lineno + line_offset,
                    message=raw_message,
                    remedy="Move the transformation to the Skifer YAML dialect or a Column rule.",
                )
            )
        if isinstance(node, ast.Call):
            attribute = _attribute_parts(node.func)
            if attribute[-3:] == ("engine", "spark", "table"):
                diagnostics.append(
                    _python_diagnostic(
                        code="portability.spark_table",
                        severity="warning",
                        file=file,
                        cell=cell,
                        line=node.lineno + line_offset,
                        message="engine.spark.table ties project code to the Spark runtime.",
                        remedy="Use the portable project preview/read entry point when available.",
                    )
                )
            if attribute[-2:] == ("engine", "_build_fqn"):
                diagnostics.append(
                    _python_diagnostic(
                        code="portability.private_api",
                        severity="warning",
                        file=file,
                        cell=cell,
                        line=node.lineno + line_offset,
                        message="engine._build_fqn is a private runtime API.",
                        remedy="Let the project entry point resolve the effective destination.",
                    )
                )
        elif isinstance(node, ast.JoinedStr) and any(
            isinstance(child, ast.Call)
            and _attribute_parts(child.func)[-1:] == ("get_target_schema",)
            for child in ast.walk(node)
        ):
            diagnostics.append(
                _python_diagnostic(
                    code="portability.fqn_rebuilt",
                    severity="warning",
                    file=file,
                    cell=cell,
                    line=node.lineno + line_offset,
                    message="A target FQN is reconstructed with get_target_schema in an f-string.",
                    remedy="Use the effective destination returned by the project entry point.",
                )
            )
    return diagnostics


def _string_template(node: ast.AST) -> str | None:
    """Preserve literal fragments and mark dynamic operands without evaluating them."""
    if isinstance(node, ast.Constant):
        if isinstance(node.value, bytes):
            return node.value.decode("utf-8", errors="replace")
        if isinstance(node.value, str):
            return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(
            part.value if isinstance(part, ast.Constant) else "{value}" for part in node.values
        )
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _string_template(node.left)
        right = _string_template(node.right)
        if left is not None or right is not None:
            return (left if left is not None else "{value}") + (
                right if right is not None else "{value}"
            )
    return None


def _statement_literal(node: ast.AST) -> bool:
    value = _string_template(node)
    if value is None:
        return False
    value = value.lstrip()
    while comment := _SQL_COMMENT.match(value):
        value = value[comment.end():].lstrip()
    return bool(
        _SQL_STATEMENT.match(value)
        and (value.split(None, 1)[0].isupper() or _SQL_CLUE.search(value))
    )


def _registered_function_spans(
    tree: ast.Module, registered_functions: set[str]
) -> tuple[tuple[int, int], ...]:
    spans = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name in registered_functions:
                spans.append((node.lineno, getattr(node, "end_lineno", node.lineno)))
    return tuple(spans)


def _inside_spans(line: int, spans: tuple[tuple[int, int], ...]) -> bool:
    return any(start <= line <= end for start, end in spans)


def _raw_sql_call(node: ast.Call) -> str | None:
    parts = _attribute_parts(node.func)
    if not parts or not any(_string_template(arg) is not None for arg in node.args):
        return None
    name = parts[-1]
    if name == "sql":
        return ".sql(...)"
    if name == "execute":
        return "DB-API .execute(...)"
    if name == "expr":
        return "expr(...)"
    if name == "selectExpr":
        return "selectExpr(...)"
    return None


def _attribute_parts(node: ast.AST) -> tuple[str, ...]:
    parts = []
    current = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if isinstance(current, ast.Name):
        parts.append(current.id)
    return tuple(reversed(parts))


def _python_diagnostic(
    *,
    code: str,
    severity: Severity,
    file: str,
    cell: int | None,
    line: int,
    message: str,
    remedy: str,
) -> LintDiagnostic:
    location = f"line {line}" if cell is None else f"cell {cell}, line {line}"
    return LintDiagnostic(code, severity, file, location, message, remedy, line)


def _lint_tracked_files(root: Path) -> list[LintDiagnostic]:
    try:
        completed = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z", "--", "."],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=3,
        )
    except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
        return [_git_unavailable_diagnostic()]
    if completed.returncode != 0:
        return [_git_unavailable_diagnostic()]

    diagnostics = []
    for raw_path in completed.stdout.split(b"\0"):
        if not raw_path:
            continue
        try:
            relative = raw_path.decode("utf-8")
        except UnicodeDecodeError:
            continue
        path = (root / relative).resolve()
        if not _is_within(path, root) or not path.is_file():
            continue
        normalized = Path(relative).as_posix()
        if path.name == ".env":
            diagnostics.append(
                LintDiagnostic(
                    code="secrets.tracked_dotenv",
                    severity="error",
                    file=normalized,
                    location="line 1",
                    message="A .env file is tracked by git.",
                    remedy="Remove .env from git tracking and add it to .gitignore.",
                    _line=1,
                )
            )
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeError):
            continue
        for line_number, line in enumerate(lines, start=1):
            match = _PROVIDER_RE.match(line)
            if match is None:
                continue
            value = match.group(1).strip()
            if path.name == ".env.template" and not value:
                continue
            diagnostics.append(
                LintDiagnostic(
                    code="provider.committed",
                    severity="error",
                    file=normalized,
                    location=f"line {line_number}",
                    message="SKIFER_PROVIDER is assigned in a tracked file.",
                    remedy=(
                        "Set SKIFER_PROVIDER only in the process environment or an untracked .env; "
                        "templates may contain only an empty name."
                    ),
                    _line=line_number,
                )
            )
    return diagnostics


def _git_unavailable_diagnostic() -> LintDiagnostic:
    return LintDiagnostic(
        code="lint.needs_destination",
        severity="info",
        file="config.yaml",
        location="git",
        message="git not available; tracked-file checks skipped.",
        remedy="Run the lint in a git worktree to check tracked secrets and provider selection.",
    )


def _relative(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root).as_posix()
    except (OSError, RuntimeError, ValueError):
        return Path(os.path.relpath(path, root)).as_posix()


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True
