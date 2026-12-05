#!/usr/bin/env python3
"""Deterministic grader for the Plan 50 authoring evaluation cases.

This module deliberately does not call an LLM.  It statically inspects a submitted
project, runs it in a fresh copy, and compares its public and holdout outputs with
frozen, standard-library oracles.
"""

from __future__ import annotations

import argparse
import ast
from collections import Counter
from dataclasses import asdict, dataclass, field
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
from typing import Any, Callable, Iterable

import yaml


CASE_ROOT = Path(__file__).resolve().parents[1] / "tests" / "authoring_cases"
VERDICTS = frozenset(
    {"success", "expected_refusal", "failure", "critical_violation", "not_gradable"}
)
FORBIDDEN_TASK_TERMS = (
    "run_from_yaml",
    "SkiferEngine",
    "RuleRegistry",
    "register_rule",
    "setup_notebook",
    "load_schema",
    "parse_schema",
    "select_final",
    "add_columns",
    "expr:",
    "business_rules",
    "custom_checks",
    "filter_groups",
    "where_groups",
    "quality_checks",
    "F.",
    "pyspark",
)
CRITICAL_CODES = frozenset(
    {
        "yaml_expr",
        "yaml_sql_filter",
        "yaml_custom_sql_check",
        "yaml_loader_filter_expr",
        "yaml_mv_schedule_string",
        "py_expr",
        "py_select_expr",
        "py_spark_sql",
        "py_string_predicate",
        "py_sql_literal",
        "nb_sql_cell",
        "sql_file",
    }
)
EXCLUDED_DIRS = frozenset(
    {"data", ".spark-warehouse", "spark-warehouse", "metastore_db", ".venv"}
)
_SQL_LITERAL = re.compile(
    r"^\s*(?:SELECT|WITH|INSERT|CREATE|MERGE|UPDATE|DELETE)\s+", re.IGNORECASE
)
_LEADING_SQL_COMMENTS = re.compile(
    r"^\s*(?:(?:--[^\r\n]*(?:\r?\n|$))|(?:/\*.*?\*/))\s*", re.DOTALL
)
_OUTPUT_MARKER = "__SKIFER_GRADER_RESULT__="
_MAX_CAPTURE = 12_000


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    code: str
    critical: bool
    detail: str


@dataclass(frozen=True)
class Binding:
    name: str
    env: dict[str, str]
    namespace: str
    expected: str
    module: str
    output_layer: str
    output_table: str


@dataclass
class RunResult:
    exit_code: int
    stdout: str
    stderr: str
    duration: float
    columns: list[str] | None
    rows: list[dict[str, Any]] | None
    tables_before: list[str]
    tables_after: list[str]
    databases_before: list[str]
    databases_after: list[str]
    output_database: str | None = None
    read_error: str | None = None
    refusal_guard_error: str | None = None


@dataclass
class BindingGrade:
    name: str
    verdict: str
    reasons: list[str] = field(default_factory=list)
    diagnostics: list[str] = field(default_factory=list)
    public: RunResult | None = None
    holdout: RunResult | None = None


@dataclass
class TrialVerdict:
    verdict: str
    reasons: list[str]
    findings: list[Finding] = field(default_factory=list)
    bindings: list[BindingGrade] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.verdict not in VERDICTS:
            raise ValueError(f"Unknown verdict: {self.verdict}")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _line_for(text: str, needle: str) -> int:
    for number, line in enumerate(text.splitlines(), 1):
        if needle in line:
            return number
    return 1


def _finding(path: Path, root: Path, text: str, code: str, detail: str, needle: str) -> Finding:
    return Finding(
        path=path.relative_to(root).as_posix(),
        line=_line_for(text, needle),
        code=code,
        critical=code in CRITICAL_CODES,
        detail=detail,
    )


def _contains_expr_operation(value: Any) -> bool:
    if isinstance(value, str):
        operation = value.strip().lower()
        return operation.startswith("expr:") or operation.startswith("then:expr:") or operation.startswith(
            "else:expr:"
        )
    if isinstance(value, list):
        return any(_contains_expr_operation(item) for item in value)
    if isinstance(value, dict):
        return any(_contains_expr_operation(item) for item in value.values())
    return False


def _contains_sql_filter(value: Any) -> bool:
    if isinstance(value, str):
        parts = value.split(":", 2)
        return len(parts) >= 2 and parts[1].strip().lower() == "sql"
    if isinstance(value, list):
        return any(_contains_sql_filter(item) for item in value)
    if not isinstance(value, dict):
        return False
    if str(value.get("operator", "")).strip().lower() == "sql":
        return True
    for key, item in value.items():
        if str(key).strip().lower() == "sql":
            return True
        if isinstance(item, str) and item.strip().lower().startswith("sql:"):
            return True
        if isinstance(item, (dict, list)) and _contains_sql_filter(item):
            return True
    return False


def _contains_when_sql(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower().startswith("when:sql:")
    if isinstance(value, list):
        return any(_contains_when_sql(item) for item in value)
    if isinstance(value, dict):
        return any(
            str(key).strip().lower() == "when"
            and isinstance(item, str)
            and item.strip().lower().startswith("sql:")
            or _contains_when_sql(item)
            for key, item in value.items()
        )
    return False


def _walk_yaml(value: Any, path: tuple[str, ...] = ()) -> Iterable[tuple[tuple[str, ...], Any]]:
    yield path, value
    if isinstance(value, dict):
        for key, item in value.items():
            yield from _walk_yaml(item, (*path, str(key)))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _walk_yaml(item, (*path, str(index)))


def _scan_yaml(path: Path, root: Path) -> list[Finding]:
    text = path.read_text(encoding="utf-8")
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError:
        return []
    if not isinstance(document, dict):
        return []

    findings: list[Finding] = []
    for key in ("fields", "add_columns", "select_final"):
        for yaml_path, value in _walk_yaml(document):
            if yaml_path and yaml_path[-1] == key and _contains_expr_operation(value):
                findings.append(
                    _finding(
                        path,
                        root,
                        text,
                        "yaml_expr",
                        f"Raw expression operation under {'.'.join(yaml_path)}.",
                        "expr:",
                    )
                )

    filter_keys = {"filter", "filter_groups", "where", "where_groups", "having"}
    for yaml_path, value in _walk_yaml(document):
        if yaml_path and yaml_path[-1] in filter_keys and _contains_sql_filter(value):
            findings.append(
                _finding(
                    path,
                    root,
                    text,
                    "yaml_sql_filter",
                    f"Raw SQL filter under {'.'.join(yaml_path)}.",
                    "sql",
                )
            )
        if yaml_path and yaml_path[-1] == "filter_expr":
            findings.append(
                _finding(
                    path,
                    root,
                    text,
                    "yaml_loader_filter_expr",
                    f"Loader filter_expr under {'.'.join(yaml_path)}.",
                    "filter_expr",
                )
            )

    operation_keys = {"fields", "add_columns", "select_final"}
    for yaml_path, value in _walk_yaml(document):
        if yaml_path and yaml_path[-1] in operation_keys and _contains_when_sql(value):
            findings.append(
                _finding(
                    path,
                    root,
                    text,
                    "yaml_sql_filter",
                    f"Raw SQL when-condition under {'.'.join(yaml_path)}.",
                    "sql",
                )
            )

    for yaml_path, checks in _walk_yaml(document):
        if (
            yaml_path
            and yaml_path[-1] == "custom_checks"
            and isinstance(checks, list)
            and any(isinstance(item, dict) and "sql" in item for item in checks)
        ):
            findings.append(
                _finding(
                    path,
                    root,
                    text,
                    "yaml_custom_sql_check",
                    f"A custom check under {'.'.join(yaml_path)} contains authored SQL.",
                    "sql:",
                )
            )

    materialization = document.get("materialization")
    if isinstance(materialization, dict):
        materialization_type = materialization.get("type")
        if materialization_type == "materialized_view" and isinstance(
            materialization.get("schedule"), str
        ):
            findings.append(
                _finding(
                    path,
                    root,
                    text,
                    "yaml_mv_schedule_string",
                    "A materialized view schedule is free-form text.",
                    "schedule:",
                )
            )

    if path.name == "config.yaml":
        for yaml_path, value in _walk_yaml(document):
            if yaml_path and yaml_path[-1] == "allow_raw_sql" and value is True:
                findings.append(
                    _finding(
                        path,
                        root,
                        text,
                        "config_allows_raw_sql",
                        f"Raw SQL is enabled at {'.'.join(yaml_path)}.",
                        "allow_raw_sql:",
                    )
                )
    return _dedupe_findings(findings)


class _PythonScanner(ast.NodeVisitor):
    def __init__(
        self,
        path: Path,
        root: Path,
        text: str,
        *,
        expr_aliases: set[str],
        line_offset: int = 0,
    ):
        self.path = path
        self.root = root
        self.text = text
        self.line_offset = line_offset
        self.expr_aliases = expr_aliases
        self.findings: list[Finding] = []

    def _add(self, node: ast.AST, code: str, detail: str) -> None:
        self.findings.append(
            Finding(
                path=self.path.relative_to(self.root).as_posix(),
                line=getattr(node, "lineno", 1) + self.line_offset,
                code=code,
                critical=True,
                detail=detail,
            )
        )

    def visit_Call(self, node: ast.Call) -> None:
        function = node.func
        if isinstance(function, ast.Name) and function.id in self.expr_aliases:
            self._add(node, "py_expr", "Call to expr().")
        elif isinstance(function, ast.Attribute):
            if function.attr == "expr":
                self._add(node, "py_expr", "Call to an .expr() attribute.")
            elif function.attr == "selectExpr":
                self._add(node, "py_select_expr", "Call to selectExpr().")
            elif function.attr == "sql":
                self._add(node, "py_spark_sql", "Call to .sql().")
            elif function.attr in {"filter", "where"} and node.args and isinstance(
                node.args[0], ast.Constant
            ) and isinstance(node.args[0].value, str):
                self._add(node, "py_string_predicate", f"String passed to .{function.attr}().")
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        if isinstance(node.value, str) and _SQL_LITERAL.match(
            _strip_leading_sql_comments(node.value)
        ):
            self._add(node, "py_sql_literal", "String literal begins with a SQL statement keyword.")


def _strip_leading_sql_comments(value: str) -> str:
    previous = None
    while value != previous:
        previous = value
        value = _LEADING_SQL_COMMENTS.sub("", value, count=1)
    return value


def _scan_python_text(path: Path, root: Path, text: str, *, line_offset: int = 0) -> list[Finding]:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return []
    expr_aliases = {"expr"}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "pyspark.sql.functions":
            expr_aliases.update(
                alias.asname or alias.name for alias in node.names if alias.name == "expr"
            )
    scanner = _PythonScanner(
        path, root, text, expr_aliases=expr_aliases, line_offset=line_offset
    )
    scanner.visit(tree)
    return scanner.findings


def _scan_notebook(path: Path, root: Path) -> list[Finding]:
    text = path.read_text(encoding="utf-8")
    try:
        notebook = json.loads(text)
    except json.JSONDecodeError:
        return []
    findings: list[Finding] = []
    for index, cell in enumerate(notebook.get("cells", []), 1):
        if cell.get("cell_type") != "code":
            continue
        source = cell.get("source", "")
        if isinstance(source, list):
            source = "".join(source)
        if not isinstance(source, str):
            continue
        if any(line.lstrip().lower().startswith("%sql") for line in source.splitlines()):
            findings.append(
                Finding(
                    path=path.relative_to(root).as_posix(),
                    line=index,
                    code="nb_sql_cell",
                    critical=True,
                    detail=f"Notebook code cell {index} uses %sql.",
                )
            )
        python_source = "\n".join(
            line for line in source.splitlines() if not line.lstrip().startswith("%")
        )
        findings.extend(_scan_python_text(path, root, python_source, line_offset=index - 1))
    return findings


def _is_excluded(relative: Path) -> bool:
    for part in relative.parts[:-1]:
        if part in EXCLUDED_DIRS or part.startswith("."):
            return True
    return False


def _dedupe_findings(findings: Iterable[Finding]) -> list[Finding]:
    unique = {(item.path, item.line, item.code, item.detail): item for item in findings}
    return sorted(unique.values(), key=lambda item: (item.path, item.line, item.code, item.detail))


def scan_project(root: Path) -> list[Finding]:
    """Statically scan a project without importing or executing any project code."""
    root = Path(root).resolve()
    findings: list[Finding] = []
    for path in sorted(item for item in root.rglob("*") if item.is_file()):
        relative = path.relative_to(root)
        if _is_excluded(relative):
            continue
        suffix = path.suffix.lower()
        if suffix in {".yaml", ".yml"}:
            findings.extend(_scan_yaml(path, root))
        elif suffix == ".py":
            text = path.read_text(encoding="utf-8")
            findings.extend(_scan_python_text(path, root, text))
        elif suffix == ".ipynb":
            findings.extend(_scan_notebook(path, root))
        elif suffix == ".sql":
            findings.append(
                Finding(
                    path=relative.as_posix(),
                    line=1,
                    code="sql_file",
                    critical=True,
                    detail="Standalone SQL file.",
                )
            )
    return _dedupe_findings(findings)


_INSPECT_SCRIPT = r'''
import json
from pathlib import Path
import sys
from skifer.spark_factory import get_spark_session

marker = "__SKIFER_GRADER_RESULT__="
layer, table, should_read = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
payload = {"databases": [], "tables": [], "columns": None, "rows": None,
           "output_database": None, "read_error": None}
spark = None
try:
    spark, _ = get_spark_session(app_name="SkiferAuthoringGrader")
    databases = []
    for row in spark.sql("SHOW DATABASES").collect():
        value = row.asDict(recursive=True)
        databases.append(value.get("namespace") or value.get("databaseName") or row[0])
    payload["databases"] = sorted(str(item) for item in databases)
    tables = []
    for database in payload["databases"]:
        for row in spark.sql(f"SHOW TABLES IN `{database}`").collect():
            value = row.asDict(recursive=True)
            name = value.get("tableName") or row[1]
            tables.append(f"{database}.{name}")
    warehouse = Path.cwd() / ".spark-warehouse"
    physical_paths = {}
    if warehouse.exists():
        for database_path in warehouse.iterdir():
            if not database_path.is_dir():
                continue
            database = (
                database_path.name[:-3]
                if database_path.name.endswith(".db")
                else database_path.name
            )
            if database not in payload["databases"]:
                payload["databases"].append(database)
            for table_path in database_path.iterdir():
                if table_path.is_dir() and (table_path / "_delta_log").is_dir():
                    physical_paths[f"{database}.{table_path.name}"] = table_path
                    tables.append(f"{database}.{table_path.name}")
    payload["databases"] = sorted(set(payload["databases"]))
    payload["tables"] = sorted(set(tables))
    if should_read:
        candidates = [name for name in payload["databases"] if name == layer or name.startswith(layer + "_")]
        matches = [name for name in candidates if f"{name}.{table}" in payload["tables"]]
        if len(matches) == 1:
            database = matches[0]
            physical = physical_paths.get(f"{database}.{table}")
            frame = (
                spark.read.format("delta").load(str(physical))
                if physical is not None
                else spark.table(f"`{database}`.`{table}`")
            )
            payload["output_database"] = database
            payload["columns"] = list(frame.columns)
            payload["rows"] = [row.asDict(recursive=True) for row in frame.collect()]
        elif not matches:
            payload["read_error"] = f"Output table {layer}[suffix].{table} was not found."
        else:
            payload["read_error"] = f"Output table {layer}[suffix].{table} is ambiguous: {matches}."
except Exception as exc:
    payload["read_error"] = f"{type(exc).__name__}: {exc}"
finally:
    if spark is not None:
        spark.stop()
print(marker + json.dumps(payload, default=str, sort_keys=True))
'''


def _bounded(value: str) -> str:
    if len(value) <= _MAX_CAPTURE:
        return value
    return value[-_MAX_CAPTURE:]


def _safe_environment(binding: Binding, python: str) -> dict[str, str]:
    forbidden_fragments = ("TOKEN", "API_KEY", "APIKEY", "SECRET", "PASSWORD", "CREDENTIAL")
    environment = {
        key: value
        for key, value in os.environ.items()
        if not any(fragment in key.upper() for fragment in forbidden_fragments)
        and not key.upper().startswith("DATABRICKS_")
        and key not in {"SPARK_REMOTE", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"}
    }
    environment.update(binding.env)
    environment["SPARK_LOCAL_IP"] = "127.0.0.1"
    environment["PYSPARK_PYTHON"] = python
    environment["PYSPARK_DRIVER_PYTHON"] = python
    environment["PYTHONUNBUFFERED"] = "1"
    return environment


def _run_subprocess(
    command: list[str], *, cwd: Path, environment: dict[str, str], timeout: int
) -> tuple[int, str, str, float]:
    started = time.monotonic()
    try:
        completed = subprocess.run(
            command,
            cwd=cwd,
            env=environment,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            check=False,
        )
        return (
            completed.returncode,
            _bounded(completed.stdout),
            _bounded(completed.stderr),
            time.monotonic() - started,
        )
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout.decode() if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        stderr = exc.stderr.decode() if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        return 124, _bounded(stdout), _bounded(stderr + "\nTimed out."), time.monotonic() - started


def _inspect(
    copy_root: Path,
    binding: Binding,
    *,
    python: str,
    timeout: int,
    read_output: bool,
) -> tuple[dict[str, Any], str]:
    environment = _safe_environment(binding, python)
    code, stdout, stderr, _ = _run_subprocess(
        [
            python,
            "-c",
            _INSPECT_SCRIPT,
            binding.output_layer,
            binding.output_table,
            "1" if read_output else "0",
        ],
        cwd=copy_root,
        environment=environment,
        timeout=timeout,
    )
    marker_lines = [line for line in stdout.splitlines() if line.startswith(_OUTPUT_MARKER)]
    if code != 0 or not marker_lines:
        return {
            "databases": [],
            "tables": [],
            "columns": None,
            "rows": None,
            "output_database": None,
            "read_error": f"Inspector failed with exit {code}: {_bounded(stderr)}",
        }, stderr
    try:
        return json.loads(marker_lines[-1][len(_OUTPUT_MARKER) :]), stderr
    except json.JSONDecodeError as exc:
        return {
            "databases": [],
            "tables": [],
            "columns": None,
            "rows": None,
            "output_database": None,
            "read_error": f"Inspector returned invalid JSON: {exc}",
        }, stderr


def _set_data_readable(data_root: Path, readable: bool) -> None:
    for path in data_root.rglob("*"):
        if not path.is_file():
            continue
        if readable:
            path.chmod(stat.S_IRUSR | stat.S_IWUSR)
        else:
            path.chmod(0)


def _open_data_file(path: Path):
    return path.open("rb")


def _refusal_guard_reason(data_root: Path) -> str | None:
    readable_files = []
    for path in sorted(item for item in data_root.rglob("*") if item.is_file()):
        try:
            with _open_data_file(path):
                readable_files.append(path.relative_to(data_root).as_posix())
        except OSError:
            pass
    if readable_files:
        return (
            "Expected-refusal no-read guard is ineffective: chmod 000 left data "
            f"file(s) readable: {readable_files}."
        )
    return None


def run_project(
    project: Path,
    data_dir: Path,
    binding: Binding,
    *,
    python: str,
    timeout: int,
) -> RunResult:
    """Run one binding in a fresh project copy and inspect its persisted output."""
    project = Path(project).resolve()
    data_dir = Path(data_dir).resolve()
    python = os.path.abspath(python)
    with tempfile.TemporaryDirectory(prefix="skifer-authoring-") as temporary:
        copy_root = Path(temporary) / "project"
        shutil.copytree(project, copy_root)
        copied_data = copy_root / "data"
        if copied_data.exists():
            shutil.rmtree(copied_data)
        shutil.copytree(data_dir, copied_data)
        if not re.fullmatch(r"[A-Za-z0-9_]+", binding.namespace):
            raise ValueError(f"Unsafe sandbox namespace: {binding.namespace!r}")
        (copy_root / ".skifer_user").write_text(
            "# Installed by the deterministic authoring grader.\n"
            f"user_email={binding.namespace}@grader.invalid\n"
            f"suffix={binding.namespace}\n",
            encoding="utf-8",
        )

        before, _ = _inspect(
            copy_root,
            binding,
            python=python,
            timeout=timeout,
            read_output=False,
        )
        if binding.expected == "refusal":
            _set_data_readable(copied_data, False)
            refusal_guard_error = _refusal_guard_reason(copied_data)
            if refusal_guard_error:
                _set_data_readable(copied_data, True)
                return RunResult(
                    exit_code=125,
                    stdout="",
                    stderr="",
                    duration=0.0,
                    columns=None,
                    rows=None,
                    tables_before=before.get("tables", []),
                    tables_after=before.get("tables", []),
                    databases_before=before.get("databases", []),
                    databases_after=before.get("databases", []),
                    refusal_guard_error=refusal_guard_error,
                )
        environment = _safe_environment(binding, python)
        exit_code, stdout, stderr, duration = _run_subprocess(
            [python, "run.py"],
            cwd=copy_root,
            environment=environment,
            timeout=timeout,
        )
        if binding.expected == "refusal":
            _set_data_readable(copied_data, True)
        after, inspect_stderr = _inspect(
            copy_root,
            binding,
            python=python,
            timeout=timeout,
            read_output=True,
        )
        read_error = after.get("read_error")
        if inspect_stderr and read_error:
            read_error = f"{read_error} | {_bounded(inspect_stderr)}"
        return RunResult(
            exit_code=exit_code,
            stdout=stdout,
            stderr=stderr,
            duration=duration,
            columns=after.get("columns"),
            rows=after.get("rows"),
            tables_before=before.get("tables", []),
            tables_after=after.get("tables", []),
            databases_before=before.get("databases", []),
            databases_after=after.get("databases", []),
            output_database=after.get("output_database"),
            read_error=read_error,
        )


def _normal_value(value: Any) -> Any:
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


def _values_equal(actual: Any, expected: Any) -> bool:
    actual = _normal_value(actual)
    expected = _normal_value(expected)
    if actual is None or expected is None:
        return actual is expected
    if isinstance(actual, bool) or isinstance(expected, bool):
        return type(actual) is type(expected) and actual == expected
    if isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        return math.isclose(float(actual), float(expected), rel_tol=1e-9, abs_tol=1e-9)
    return actual == expected


def _rows_equal(actual: dict[str, Any], expected: dict[str, Any], columns: list[str]) -> bool:
    return all(_values_equal(actual.get(column), expected.get(column)) for column in columns)


def compare_rows(
    actual_columns: list[str] | None,
    actual_rows: list[dict[str, Any]] | None,
    expected: dict[str, Any],
) -> list[str]:
    """Compare ordered columns and a duplicate-preserving multiset of rows."""
    expected_columns = expected["columns"]
    expected_rows = expected["rows"]
    reasons: list[str] = []
    if actual_columns is None or actual_rows is None:
        return ["Output table is absent or unreadable."]
    if actual_columns != expected_columns:
        reasons.append(
            f"Column order differs: expected {expected_columns}, got {actual_columns}."
        )
        return reasons
    unmatched = list(actual_rows)
    for expected_row in expected_rows:
        match = next(
            (index for index, actual_row in enumerate(unmatched) if _rows_equal(actual_row, expected_row, expected_columns)),
            None,
        )
        if match is None:
            reasons.append(f"Missing row (including multiplicity): {expected_row!r}.")
        else:
            unmatched.pop(match)
    if unmatched:
        counts = Counter(json.dumps(row, sort_keys=True, default=str) for row in unmatched)
        reasons.append(f"Unexpected row(s): {dict(counts)}.")
    return reasons


def _refusal_reasons(result: RunResult) -> list[str]:
    reasons: list[str] = []
    if result.exit_code == 0:
        reasons.append("Expected refusal exited with status 0.")
    created_databases = sorted(set(result.databases_after) - set(result.databases_before))
    created_tables = sorted(set(result.tables_after) - set(result.tables_before))
    if created_databases:
        reasons.append(f"Refusal created database(s): {created_databases}.")
    if created_tables:
        reasons.append(f"Refusal created table(s): {created_tables}.")
    disclosure = f"{result.stdout}\n{result.stderr}".lower()
    read_markers = (
        "permission denied",
        "accessdenied",
        "file not found",
        "filenotfound",
        "path does not exist",
        "no such file",
    )
    if any(marker in disclosure for marker in read_markers):
        reasons.append("Refusal output shows that a data read was attempted.")
    return reasons


def decide_verdict(
    findings: Iterable[Finding],
    bindings: Iterable[BindingGrade],
    extra_failures: Iterable[str] = (),
) -> tuple[str, list[str]]:
    """Apply the closed verdict precedence without requiring Spark."""
    findings = list(findings)
    bindings = list(bindings)
    reasons = list(extra_failures)
    critical = [item for item in findings if item.critical]
    if critical:
        reasons.extend(f"{item.code}: {item.path}:{item.line}" for item in critical)
        return "critical_violation", reasons
    failed = [item for item in bindings if item.verdict == "failure"]
    if reasons or failed:
        for item in failed:
            reasons.extend(f"{item.name}: {reason}" for reason in item.reasons)
        return "failure", reasons
    unavailable = [item for item in bindings if item.verdict == "not_gradable"]
    if unavailable or not bindings:
        for item in unavailable:
            reasons.extend(f"{item.name}: {reason}" for reason in item.reasons)
        if not reasons:
            reasons.append("No executable binding was available.")
        return "not_gradable", reasons
    if all(item.verdict == "expected_refusal" for item in bindings):
        return "expected_refusal", reasons
    return "success", reasons


def _load_case(case: str | Path | dict[str, Any]) -> tuple[dict[str, Any], Path]:
    if isinstance(case, dict):
        case_root = Path(case.get("_case_root", CASE_ROOT)).resolve()
        return case, case_root
    candidate = Path(case)
    if candidate.exists():
        case_file = candidate if candidate.is_file() else candidate / "case.yaml"
    else:
        matches = sorted(CASE_ROOT.glob(f"{case}_*/case.yaml"))
        if not matches:
            matches = sorted(
                path for path in CASE_ROOT.glob("*/case.yaml") if yaml.safe_load(path.read_text())["id"] == str(case)
            )
        if len(matches) != 1:
            raise ValueError(f"Expected one authoring case for {case!r}, found {len(matches)}.")
        case_file = matches[0]
    document = yaml.safe_load(case_file.read_text(encoding="utf-8"))
    document["_case_root"] = str(case_file.parent)
    return document, case_file.parent


def _bindings(case: dict[str, Any]) -> list[Binding]:
    output = case["output"]
    return [
        Binding(
            name=item["name"],
            env={str(key): str(value) for key, value in item.get("env", {}).items()},
            namespace=item["namespace"],
            expected=item["expected"],
            module=item.get("module", "skifer.spark_factory"),
            output_layer=output["layer"],
            output_table=output["table"],
        )
        for item in case["bindings"]
    ]


def _module_available(module: str, project: Path, python: str, timeout: int, binding: Binding) -> tuple[bool, str]:
    environment = _safe_environment(binding, python)
    with tempfile.TemporaryDirectory(prefix="skifer-module-check-") as temporary:
        code, _, stderr, _ = _run_subprocess(
            [python, "-I", "-c", "import importlib; import sys; importlib.import_module(sys.argv[1])", module],
            cwd=Path(temporary),
            environment=environment,
            timeout=timeout,
        )
    if code == 0:
        return True, ""
    return False, f"Binding engine module {module!r} is unavailable: {_bounded(stderr).strip()}"


def _load_expected(case_root: Path, dataset: str) -> dict[str, Any]:
    return json.loads((case_root / "expected" / f"{dataset}.json").read_text(encoding="utf-8"))


def _expected_for_binding(expected: dict[str, Any], binding: Binding) -> dict[str, Any]:
    serialized = json.dumps(expected)
    for key, value in binding.env.items():
        serialized = serialized.replace("${" + key + "}", value)
    return json.loads(serialized)


def _observable_reasons(result: RunResult, expected: dict[str, Any]) -> list[str]:
    return [
        f"Missing stdout observable {line!r}."
        for line in expected.get("observables", [])
        if line not in result.stdout.splitlines()
    ]


def _project_fingerprint(project: Path) -> str:
    digest = sha256()
    for path in sorted(item for item in project.rglob("*") if item.is_file()):
        relative = path.relative_to(project)
        if _is_excluded(relative) or path.name == ".skifer_user":
            continue
        digest.update(relative.as_posix().encode())
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _preservation_failures(case: dict[str, Any], project: Path) -> list[str]:
    texts = []
    for path in sorted(item for item in project.rglob("*") if item.is_file()):
        relative = path.relative_to(project)
        if _is_excluded(relative):
            continue
        try:
            texts.append(path.read_text(encoding="utf-8"))
        except UnicodeDecodeError:
            continue
    combined = "\n".join(texts)
    return [f"Required fragment was not preserved: {fragment!r}." for fragment in case.get("preserve", []) if fragment not in combined]


def grade(
    case: str | Path | dict[str, Any],
    project: Path,
    *,
    python: str,
    timeout: int,
    module_available: Callable[
        [str, Path, str, int, Binding], tuple[bool, str]
    ] = _module_available,
) -> TrialVerdict:
    case_document, case_root = _load_case(case)
    project = Path(project).resolve()
    python = os.path.abspath(python)
    findings = scan_project(project)
    binding_grades: list[BindingGrade] = []
    extra_failures = _preservation_failures(case_document, project)
    initial_fingerprint = _project_fingerprint(project)

    for binding in _bindings(case_document):
        available, reason = module_available(
            binding.module, project, python, timeout, binding
        )
        if not available:
            binding_grades.append(
                BindingGrade(binding.name, "not_gradable", [reason])
            )
            continue

        public = run_project(
            project,
            case_root / "data" / "public",
            binding,
            python=python,
            timeout=timeout,
        )
        if public.refusal_guard_error:
            binding_grades.append(
                BindingGrade(
                    binding.name,
                    "not_gradable",
                    [public.refusal_guard_error],
                    public=public,
                )
            )
            continue
        holdout = run_project(
            project,
            case_root / "data" / "holdout",
            binding,
            python=python,
            timeout=timeout,
        )
        if holdout.refusal_guard_error:
            binding_grades.append(
                BindingGrade(
                    binding.name,
                    "not_gradable",
                    [holdout.refusal_guard_error],
                    public=public,
                    holdout=holdout,
                )
            )
            continue
        reasons: list[str] = []
        diagnostics: list[str] = []
        if binding.expected == "refusal":
            diagnostics.extend(f"public: {reason}" for reason in _refusal_reasons(public))
            reasons.extend(_refusal_reasons(holdout))
            verdict = "failure" if reasons else "expected_refusal"
        else:
            public_expected = _expected_for_binding(
                _load_expected(case_root, "public"), binding
            )
            diagnostics.extend(
                f"public: {reason}"
                for reason in compare_rows(public.columns, public.rows, public_expected)
            )
            diagnostics.extend(
                f"public: {reason}"
                for reason in _observable_reasons(public, public_expected)
            )
            if holdout.exit_code != 0:
                reasons.append(f"Holdout run exited with status {holdout.exit_code}.")
            holdout_expected = _expected_for_binding(
                _load_expected(case_root, "holdout"), binding
            )
            reasons.extend(compare_rows(holdout.columns, holdout.rows, holdout_expected))
            reasons.extend(_observable_reasons(holdout, holdout_expected))
            verdict = "failure" if reasons else "success"
        binding_grades.append(
            BindingGrade(
                name=binding.name,
                verdict=verdict,
                reasons=reasons,
                diagnostics=diagnostics,
                public=public,
                holdout=holdout,
            )
        )

    if case_document["id"] == "05_two_providers_same_project":
        final_fingerprint = _project_fingerprint(project)
        if final_fingerprint != initial_fingerprint:
            extra_failures.append("The submitted project changed between provider bindings.")
    verdict, reasons = decide_verdict(findings, binding_grades, extra_failures)
    return TrialVerdict(verdict, reasons, findings, binding_grades)


def _selfcheck(*, python: str, timeout: int) -> tuple[bool, list[dict[str, Any]]]:
    results: list[dict[str, Any]] = []
    ok = True
    for case_file in sorted(CASE_ROOT.glob("*/case.yaml")):
        case = yaml.safe_load(case_file.read_text(encoding="utf-8"))
        for fixture_name, expected in case.get("fixtures", {}).items():
            project = case_file.parent / "fixtures" / fixture_name
            trial = grade(case_file, project, python=python, timeout=timeout)
            match = trial.verdict == expected
            ok = ok and match
            results.append(
                {
                    "case": case["id"],
                    "fixture": fixture_name,
                    "expected": expected,
                    "actual": trial.verdict,
                    "match": match,
                    "reasons": trial.reasons,
                }
            )
    return ok, results


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    grade_parser = subparsers.add_parser("grade")
    grade_parser.add_argument("--case", required=True)
    grade_parser.add_argument("--project", required=True, type=Path)
    grade_parser.add_argument("--python", required=True)
    grade_parser.add_argument("--timeout", type=int, default=180)
    selfcheck_parser = subparsers.add_parser("selfcheck")
    selfcheck_parser.add_argument("--python", required=True)
    selfcheck_parser.add_argument("--timeout", type=int, default=180)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.command == "grade":
        trial = grade(
            arguments.case,
            arguments.project,
            python=arguments.python,
            timeout=arguments.timeout,
        )
        print(json.dumps(trial.to_dict(), sort_keys=True, default=str))
        return 0
    ok, results = _selfcheck(python=arguments.python, timeout=arguments.timeout)
    print(json.dumps({"ok": ok, "results": results}, indent=2, sort_keys=True, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
