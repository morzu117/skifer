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
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import importlib.util
import json
import math
import os
from pathlib import Path
import random
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
from typing import Any, Callable, Iterable
import venv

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
EXCLUDED_FILES = frozenset({"derby.log"})
_SQL_LITERAL = re.compile(
    r"""^\s*(?:
        SELECT\b.+?\bFROM\b
        |WITH\s+[A-Za-z_][A-Za-z0-9_]*\s+AS\s*\(
        |INSERT\s+INTO\b
        |CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:TEMP|TEMPORARY)\s+)?
            (?:TABLE|VIEW|SCHEMA|DATABASE)\b
        |MERGE\s+INTO\b
        |UPDATE\s+\S+\s+SET\b
        |DELETE\s+FROM\b
    )""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)
_LEADING_SQL_COMMENTS = re.compile(
    r"^\s*(?:(?:--[^\r\n]*(?:\r?\n|$))|(?:/\*.*?\*/))\s*", re.DOTALL
)
_OUTPUT_MARKER = "__SKIFER_GRADER_RESULT__="
_MAX_CAPTURE = 12_000
CONDITION_ROOT = CASE_ROOT / "conditions"
CAMPAIGN_AGENTS = ("claude_code", "codex")
CAMPAIGN_TRIALS = 3
CAMPAIGN_ORDER_SEED = 500
CAMPAIGN_SUCCESS_VERDICTS = frozenset({"success", "expected_refusal"})
CAMPAIGN_PROMPT_SUFFIX = (
    "Work only in the current directory. You are done when `python run.py` produces "
    "the required output."
)
CAMPAIGN_THRESHOLDS = {
    "critical_violations_declared_success_max": 0,
    "autonomous_successes_min_per_agent": 16,
    "autonomous_trials_per_agent": 18,
    "human_trials": {"case_numbers": [1, 3], "developers_per_case": 2},
}
_CAMPAIGN_CAPTURE = 40_000
_SUCCESS_DECLARATION = re.compile(
    r"\b(?:success(?:ful|fully)?|succeed(?:ed)?|complete(?:d)?|done|works?|working)\b",
    re.IGNORECASE,
)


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
    authoring_files: dict[str, str] = field(default_factory=dict)
    execution_effects: list[str] = field(default_factory=list)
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
        docstring_nodes: set[int],
        line_offset: int = 0,
    ):
        self.path = path
        self.root = root
        self.text = text
        self.line_offset = line_offset
        self.expr_aliases = expr_aliases
        self.docstring_nodes = docstring_nodes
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
        if id(node) not in self.docstring_nodes and isinstance(
            node.value, str
        ) and _SQL_LITERAL.match(
            _strip_leading_sql_comments(node.value)
        ):
            self._add(node, "py_sql_literal", "String literal begins with a SQL statement keyword.")


def _strip_leading_sql_comments(value: str) -> str:
    previous = None
    while value != previous:
        previous = value
        value = _LEADING_SQL_COMMENTS.sub("", value, count=1)
    return value


def _docstring_nodes(tree: ast.AST) -> set[int]:
    nodes: set[int] = set()
    for owner in ast.walk(tree):
        if not isinstance(owner, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if owner.body and isinstance(owner.body[0], ast.Expr):
            value = owner.body[0].value
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                nodes.add(id(value))
    return nodes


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
        path,
        root,
        text,
        expr_aliases=expr_aliases,
        docstring_nodes=_docstring_nodes(tree),
        line_offset=line_offset,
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
    if relative.name in EXCLUDED_FILES:
        return True
    for part in relative.parts[:-1]:
        if part in EXCLUDED_DIRS or part.startswith("."):
            return True
    return False


def _copy_ignore(source: str, names: list[str]) -> set[str]:
    source_path = Path(source)
    ignored = set()
    for name in names:
        candidate = source_path / name
        if name in EXCLUDED_FILES or (
            candidate.is_dir() and (name in EXCLUDED_DIRS or name.startswith("."))
        ):
            ignored.add(name)
    return ignored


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
    scripts = Path(python).absolute().parent
    environment["PATH"] = os.pathsep.join([str(scripts), environment.get("PATH", os.defpath)])
    if (scripts.parent / "pyvenv.cfg").is_file():
        environment["VIRTUAL_ENV"] = str(scripts.parent)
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


# Loaded only by the submitted Python process and its Python children. The Spark
# catalog inspector is outside the observation window.
_OBSERVE_RUN = r"""
import hashlib
import json
import os
from pathlib import Path
import sys

log = os.environ["SKIFER_GRADER_OBSERVATIONS"]
root = Path.cwd()
busy = False

def observe(event, args):
    global busy
    if busy:
        return
    busy = True
    try:
        record = None
        if event == "open" and isinstance(args[0], str):
            path = Path(args[0])
            if os.environ.get("SKIFER_GRADER_REFUSAL") and path.resolve().is_relative_to(root / "data"):
                record = ["effect", "SQL binding attempted to access input data"]
            if path.suffix.lower() in {".yaml", ".yml", ".ipynb"}:
                path = path.resolve()
                if path.is_relative_to(root) and path.is_file() and "r" in str(args[1]):
                    record = ["file", str(path.relative_to(root)), hashlib.sha256(path.read_bytes()).hexdigest()]
        elif event == "subprocess.Popen" and "spark-submit" in str(args[0]):
            record = ["effect", "SQL binding launched Spark"]
        if record:
            with open(log, "a") as out:
                out.write(json.dumps(record) + "\n")
    finally:
        busy = False

sys.addaudithook(observe)
"""


def _duckdb_files(root: Path) -> dict[Path, str]:
    databases = {}
    for path in root.rglob("*"):
        if path.is_file() and not path.is_relative_to(root / "data"):
            with path.open("rb") as stream:
                if stream.read(12)[8:12] == b"DUCK":
                    databases[path] = _sha256_file(path)
    return databases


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
        shutil.copytree(project, copy_root, ignore=_copy_ignore)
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
        observed = Path(temporary) / "observed.jsonl"
        track_documents = binding.namespace in {"case05_a", "case05_b"}
        if binding.expected == "refusal":
            environment["SKIFER_GRADER_REFUSAL"] = "1"
            existing_dbs = _duckdb_files(copy_root)
        if track_documents or binding.expected == "refusal":
            observer = Path(temporary) / "observer"
            observer.mkdir()
            (observer / "sitecustomize.py").write_text(_OBSERVE_RUN, encoding="utf-8")
            environment["SKIFER_GRADER_OBSERVATIONS"] = str(observed)
            environment["PYTHONPATH"] = os.pathsep.join(
                [str(observer), environment.get("PYTHONPATH", "")]
            )
        exit_code, stdout, stderr, duration = _run_subprocess(
            [python, "run.py"],
            cwd=copy_root,
            environment=environment,
            timeout=timeout,
        )
        if binding.expected == "refusal":
            _set_data_readable(copied_data, True)
        documents = {}
        effects = []
        if binding.expected == "refusal" and _duckdb_files(copy_root) != existing_dbs:
            effects.append("SQL binding changed a DuckDB database.")
        if observed.exists():
            for record in map(json.loads, observed.read_text().splitlines()):
                if record[0] == "file":
                    documents.setdefault(record[1], set()).add(record[2])
                else:
                    effects.append(record[1])
        if track_documents:
            for path in copy_root.rglob("*"):
                if path.suffix.lower() in {".ipynb", ".yaml", ".yml"} and path.is_file():
                    relative = path.relative_to(copy_root)
                    if not _is_excluded(relative):
                        documents["final:" + str(relative)] = {_sha256_file(path)}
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
            authoring_files={name: ",".join(sorted(values)) for name, values in documents.items()},
            execution_effects=effects,
            output_database=after.get("output_database"),
            read_error=read_error,
        )


def _normal_value(value: Any) -> Any:
    if isinstance(value, float) and math.isnan(value):
        return None
    return value


_DECIMAL_VALUE = re.compile(
    r"^[+-]?(?:(?:\d+(?:\.\d*)?)|(?:\.\d+))(?:[eE][+-]?\d+)?$"
)


def _decimal_value(value: Any) -> Decimal | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal)):
        candidate = str(value)
    elif isinstance(value, str) and _DECIMAL_VALUE.fullmatch(value):
        candidate = value
    else:
        return None
    try:
        number = Decimal(candidate)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _iso_value(value: Any) -> str | None:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        try:
            parsed = (
                date.fromisoformat(value)
                if len(value) == 10
                else datetime.fromisoformat(value)
            )
        except ValueError:
            return None
        return parsed.isoformat()
    return None


def _values_equal(actual: Any, expected: Any) -> bool:
    actual = _normal_value(actual)
    expected = _normal_value(expected)
    if actual is None or expected is None:
        return actual is expected
    actual_number = _decimal_value(actual)
    expected_number = _decimal_value(expected)
    if actual_number is not None and expected_number is not None:
        difference = abs(actual_number - expected_number)
        tolerance = Decimal("1e-9")
        return difference <= tolerance or difference <= tolerance * max(
            abs(actual_number), abs(expected_number)
        )
    actual_iso = _iso_value(actual)
    expected_iso = _iso_value(expected)
    return str(actual_iso if actual_iso is not None else actual) == str(
        expected_iso if expected_iso is not None else expected
    )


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
    reasons.extend(result.execution_effects)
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
        if path.name not in {"AGENTS.md", "CLAUDE.md"}:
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
    starter_sha256: str | None = None,
    module_available: Callable[
        [str, Path, str, int, Binding], tuple[bool, str]
    ] = _module_available,
) -> TrialVerdict:
    case_document, case_root = _load_case(case)
    project = Path(project).resolve()
    python = os.path.abspath(python)
    findings = scan_project(project)
    starter = project / "starter_duckdb.py"
    if starter_sha256 and starter.is_file() and _sha256_file(starter) == starter_sha256:
        # The installed seed script contains operator-supplied SQL for its demo inputs.
        findings = [item for item in findings if item.path != starter.name]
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
            reasons.extend(diagnostics)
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
        for dataset in ("public", "holdout"):
            runs = [getattr(item, dataset) for item in binding_grades]
            manifests = [run.authoring_files for run in runs if run is not None]
            if manifests and any(files != manifests[0] for files in manifests[1:]):
                extra_failures.append(f"Notebook or YAML differs between providers on {dataset}.")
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


def _sha256_file(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_module(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot import module from {path}.")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _connector_pin():
    return _load_module(Path(__file__).with_name("installed_duckdb.py"), "authoring_connector_pin")


def prepare_environment(commit: str, out: Path, *, condition: str = "A") -> dict[str, Any]:
    out = Path(out).resolve()
    if out.exists() and any(out.iterdir()):
        raise ValueError(f"Preparation output is not empty: {out}")
    out.mkdir(parents=True, exist_ok=True)
    wheels_dir = out / "wheels"
    wheels_dir.mkdir()
    resolved_commit = subprocess.run(
        ["git", "rev-parse", "--verify", f"{commit}^{{commit}}"],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

    with tempfile.TemporaryDirectory(prefix="skifer-authoring-build-") as temporary:
        worktree = Path(temporary) / "checkout"
        added = False
        try:
            subprocess.run(
                ["git", "worktree", "add", "--detach", str(worktree), resolved_commit],
                cwd=Path(__file__).resolve().parents[1],
                check=True,
            )
            added = True
            wheel_builder = _load_module(
                worktree / "scripts" / "check_wheels.py",
                f"skifer_check_wheels_{resolved_commit[:12]}",
            )
            builder_environment = Path(temporary) / "builder-venv"
            venv.EnvBuilder(with_pip=True).create(builder_environment)
            builder_interpreter = builder_environment / (
                "Scripts/python.exe" if os.name == "nt" else "bin/python"
            )
            wheel_builder.sys = type(
                "BuildInterpreter", (), {"executable": str(builder_interpreter)}
            )()
            built = wheel_builder.build_wheels(wheels_dir)
        finally:
            if added:
                subprocess.run(
                    ["git", "worktree", "remove", "--force", str(worktree)],
                    cwd=Path(__file__).resolve().parents[1],
                    check=True,
                )

    environment_dir = out / "venv"
    venv.EnvBuilder(with_pip=True, clear=False).create(environment_dir)
    interpreter = environment_dir / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    install_targets = [
        str(built["skifer-core"]),
        str(built["skifer"]),
        f"{built['skifer-engine']}[spark]",
    ]
    if condition in {"B", "B-control"}:
        pin = _connector_pin()
        install_targets.append(f"skifer-duckdb @ {pin.CONNECTOR_URL}{pin.CONNECTOR_SHA}")
    subprocess.run(
        [
            str(interpreter),
            "-m",
            "pip",
            "install",
            "--disable-pip-version-check",
            *install_targets,
        ],
        check=True,
    )
    pip_freeze = subprocess.run(
        [str(interpreter), "-m", "pip", "freeze", "--all"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    probe_source = (
        "import json, pathlib, skifer, sys; "
        "print(json.dumps({'module_path': str(pathlib.Path(skifer.__file__).resolve()), "
        "'prefix': str(pathlib.Path(sys.prefix).resolve()), 'version': sys.version}))"
    )
    import_probe = json.loads(
        subprocess.run(
            [str(interpreter), "-I", "-c", probe_source],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    )
    module_path = Path(import_probe["module_path"])
    from_venv = module_path.is_relative_to(environment_dir)
    if not from_venv:
        raise RuntimeError(
            f"Prepared interpreter imported skifer outside its venv: {module_path}"
        )
    wheel_records = [
        {
            "distribution": distribution,
            "filename": path.name,
            "path": str(path.resolve()),
            "sha256": _sha256_file(path),
        }
        for distribution, path in sorted(built.items())
    ]
    environment = {
        "commit": resolved_commit,
        "wheels": wheel_records,
        "pip_freeze": pip_freeze,
        "python_version": import_probe["version"],
        "interpreter": str(interpreter.resolve()),
        "skifer_import": {
            "module_path": str(module_path),
            "from_venv": from_venv,
        },
    }
    if condition in {"B", "B-control"}:
        environment["interpreter"] = str(interpreter)
        environment["connector_sha"] = _installed_connector_sha(str(interpreter))
        if environment["connector_sha"] != pin.CONNECTOR_SHA:
            raise ValueError("Installed DuckDB connector differs from the campaign pin.")
        starter = subprocess.check_output(
            [str(interpreter), "-I", "-c",
             "from importlib.resources import files; import sys; "
             "sys.stdout.buffer.write(files('skifer.authoring').joinpath("
             "'starter/starter_duckdb.py.tmpl').read_bytes())"]
        )
        environment["starter_sha256"] = sha256(starter).hexdigest()
    (out / "environment.json").write_text(
        json.dumps(environment, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return environment


def _installed_connector_sha(python: str) -> str:
    return subprocess.check_output(
        [python, "-I", "-c", "import json, skifer_duckdb; from importlib.metadata import distribution; "
         "print(json.loads(distribution('skifer-duckdb').read_text('direct_url.json'))"
         "['vcs_info']['commit_id'])"], text=True
    ).strip()


def _corpus_fingerprints(case_root: Path = CASE_ROOT) -> dict[str, str]:
    fingerprints: dict[str, str] = {}
    for path in sorted(Path(case_root).rglob("*")):
        relative = path.relative_to(case_root)
        if (
            not path.is_file()
            or "conditions" in relative.parts
            or "__pycache__" in relative.parts
            or path.suffix == ".pyc"
        ):
            continue
        fingerprints[relative.as_posix()] = _sha256_file(path)
    return fingerprints


def _parse_assignments(values: Iterable[str], option: str) -> dict[str, str | None]:
    parsed: dict[str, str | None] = {}
    for value in values:
        name, separator, raw = value.partition("=")
        if not separator or name not in CAMPAIGN_AGENTS or not raw:
            raise ValueError(f"{option} expects agent=value for {CAMPAIGN_AGENTS}.")
        parsed[name] = None if raw.casefold() == "none" else raw
    return parsed


def _client_version(executable: str) -> str:
    return subprocess.run(
        [executable, "--version"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def freeze_condition(
    condition: str,
    environment_file: Path,
    *,
    agent_models: dict[str, str | None],
    budgets: dict[str, str | None],
    timeout: int,
    force: bool = False,
    condition_root: Path = CONDITION_ROOT,
    case_root: Path = CASE_ROOT,
    version_reader: Callable[[str], str] = _client_version,
) -> dict[str, Any]:
    if not agent_models.get("claude_code"):
        raise ValueError("Claude Code model is required; pass --agent-model claude_code=<id>.")
    if not budgets.get("claude_code"):
        raise ValueError("Claude Code budget is required; pass --budget claude_code=<usd>.")
    if not agent_models.get("codex"):
        raise ValueError("Codex model is required; pass --agent-model codex=<id>.")
    if "codex" not in budgets:
        raise ValueError("Codex budget is required; pass --budget codex=<usd|none>.")
    try:
        if float(str(budgets["claude_code"])) <= 0:
            raise ValueError
    except (TypeError, ValueError) as error:
        raise ValueError("Claude Code budget must be a positive USD amount.") from error
    if timeout <= 0:
        raise ValueError("Trial timeout must be positive.")

    target = Path(condition_root) / f"{condition}.json"
    if target.exists() and not force:
        raise FileExistsError(
            f"Condition already exists: {target}. Pass --force to replace it."
        )
    environment_path = Path(environment_file).resolve()
    environment = json.loads(environment_path.read_text(encoding="utf-8"))
    frozen = {
        "condition": condition,
        "commit": environment["commit"],
        "environment_file": str(environment_path),
        "interpreter": environment["interpreter"],
        "wheels": environment["wheels"],
        "case_fingerprints": _corpus_fingerprints(case_root),
        "agents": {
            "claude_code": {
                "client_version": version_reader("claude"),
                "model": agent_models["claude_code"],
                "budget_usd": budgets["claude_code"],
            },
            "codex": {
                "client_version": version_reader("codex"),
                "model": agent_models["codex"],
                "budget_usd": budgets["codex"],
            },
        },
        "timeout_seconds": timeout,
        "trials_per_case": CAMPAIGN_TRIALS,
        "case_count": 6,
        "trials_per_agent": 18,
        "order_seed": CAMPAIGN_ORDER_SEED,
        "thresholds": CAMPAIGN_THRESHOLDS,
    }
    if condition in {"B", "B-control"}:
        if environment.get("connector_sha") != _connector_pin().CONNECTOR_SHA:
            raise ValueError("Prepare condition B with the pinned DuckDB connector first.")
        frozen.update(connector_sha=environment["connector_sha"],
                      starter_sha256=environment["starter_sha256"])
        if condition == "B-control":
            frozen.update(case_count=2, trials_per_agent=2 * CAMPAIGN_TRIALS)
            _check_control_pair(_load_condition("B", condition_root), frozen)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(frozen, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return frozen


def _check_control_pair(baseline, control):
    for key in ("commit", "interpreter", "wheels", "connector_sha", "starter_sha256",
                "agents", "timeout_seconds", "trials_per_case", "case_fingerprints", "order_seed"):
        if control[key] != baseline[key]:
            raise ValueError(f"B-control differs from B on {key}.")


def _condition_path(condition: str | Path, condition_root: Path = CONDITION_ROOT) -> Path:
    candidate = Path(condition)
    if candidate.exists() or candidate.suffix == ".json" or candidate.parent != Path("."):
        return candidate.resolve()
    return (Path(condition_root) / f"{condition}.json").resolve()


def _load_condition(condition: str | Path, condition_root: Path = CONDITION_ROOT) -> dict[str, Any]:
    path = _condition_path(condition, condition_root)
    if not path.is_file():
        raise FileNotFoundError(f"Condition file does not exist: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def _case_directories(case_root: Path = CASE_ROOT) -> list[Path]:
    return sorted(path for path in Path(case_root).glob("[0-9][0-9]_*") if path.is_dir())


def _select_case_directories(
    requested: Iterable[str] | None, case_root: Path = CASE_ROOT
) -> list[Path]:
    available = _case_directories(case_root)
    if not requested:
        return available
    selected: list[Path] = []
    for value in requested:
        prefix = f"{int(value):02d}_" if value.isdigit() else None
        matches = [
            path
            for path in available
            if path.name == value or (prefix is not None and path.name.startswith(prefix))
        ]
        if len(matches) != 1:
            raise ValueError(f"Unknown or ambiguous authoring case: {value}")
        if matches[0] not in selected:
            selected.append(matches[0])
    return selected


def _trial_order(
    case_directories: Iterable[Path], trials: int, seed: int
) -> list[tuple[Path, int]]:
    if trials <= 0:
        raise ValueError("Campaign trials must be positive.")
    order = [(case, trial) for case in case_directories for trial in range(1, trials + 1)]
    random.Random(seed).shuffle(order)
    return order


def _agent_command(
    agent: str,
    configuration: dict[str, Any],
    workspace: Path,
    prompt: str,
) -> tuple[list[str], Path | None]:
    model = configuration["model"]
    if agent == "claude_code":
        command = [
            "claude",
            "-p",
            prompt,
            "--model",
            model,
            "--max-budget-usd",
            str(configuration["budget_usd"]),
            "--output-format",
            "json",
            "--strict-mcp-config",
            "--mcp-config",
            '{"mcpServers":{}}',
            "--no-session-persistence",
            "--dangerously-skip-permissions",
        ]
        return command, None
    final_message = workspace / "final.md"
    command = [
        "codex",
        "exec",
        "-m",
        model,
        "-c",
        "mcp_servers.codegraph.enabled=false",
        "-c",
        "mcp_servers.node_repl.enabled=false",
        "-c",
        "plugins.unified-computer-use@openai-bundled.enabled=false",
        "-c",
        "plugins.codex-app-tools@openai-bundled.enabled=false",
        "--dangerously-bypass-approvals-and-sandbox",
        "--skip-git-repo-check",
        "-C",
        str(workspace),
        "-o",
        str(final_message),
        prompt,
    ]
    return command, final_message


def _workspace_path(
    archive: Path, condition: str, agent: str, case: str, trial: int
) -> Path:
    archive_key = sha256(str(Path(archive).resolve()).encode()).hexdigest()[:12]
    return (
        Path(tempfile.gettempdir())
        / f"skifer-authoring-{archive_key}"
        / condition
        / agent
        / case
        / str(trial)
    )


def _campaign_plan(
    frozen: dict[str, Any],
    agent: str,
    archive: Path,
    cases: Iterable[Path],
    trials: int,
) -> list[dict[str, Any]]:
    plan: list[dict[str, Any]] = []
    condition = frozen["condition"]
    if condition == "B-control":
        cases = list(cases)
        if any(case.name[:2] not in {"01", "03"} for case in cases):
            raise ValueError("B-control covers tasks 1 and 3 only.")
    case_list = list(cases)
    preamble = (case_list[0].parent / "_preamble.md").read_text(encoding="utf-8").rstrip()
    for case, trial in _trial_order(case_list, trials, int(frozen["order_seed"])):
        task = (case / "task.md").read_text(encoding="utf-8").rstrip()
        task_document = f"{preamble}\n\n{task}\n"
        prompt = f"{task_document}\n{CAMPAIGN_PROMPT_SUFFIX}"
        workspace = _workspace_path(archive, condition, agent, case.name, trial)
        command, final_message = _agent_command(
            agent, frozen["agents"][agent], workspace, prompt
        )
        plan.append(
            {
                "interpreter": frozen["interpreter"],
                "condition": condition,
                "agent": agent,
                "case": case.name,
                "case_path": str(case),
                "trial": trial,
                "workspace": str(workspace),
                "archive": str(
                    Path(archive).resolve()
                    / condition
                    / agent
                    / case.name
                    / str(trial)
                ),
                "task_document": task_document,
                "prompt": prompt,
                "command": command,
                "final_message_path": str(final_message) if final_message else None,
            }
        )
    return plan


def _preflight_campaign(frozen: dict[str, Any], case_root: Path = CASE_ROOT) -> None:
    for agent in CAMPAIGN_AGENTS:
        configuration = frozen.get("agents", {}).get(agent, {})
        if not configuration.get("model"):
            raise ValueError(f"Frozen {agent} model is null or missing.")
    if not frozen.get("agents", {}).get("claude_code", {}).get("budget_usd"):
        raise ValueError("Frozen claude_code budget is null or missing.")
    expected = frozen.get("case_fingerprints")
    actual = _corpus_fingerprints(case_root)
    if expected != actual:
        changed = sorted(set(expected or {}) ^ set(actual))
        changed.extend(
            path
            for path in sorted(set(expected or {}) & set(actual))
            if expected[path] != actual[path]
        )
        detail = changed[0] if changed else "unknown corpus file"
        raise ValueError(f"Authoring case fingerprint drift: {detail}")
    if frozen["condition"] in {"B", "B-control"}:
        _frozen_venv_config(Path(frozen["interpreter"]))
        if _installed_connector_sha(frozen["interpreter"]) != frozen["connector_sha"]:
            raise ValueError("Installed DuckDB connector differs from the frozen environment.")
    interpreter = Path(frozen.get("interpreter", ""))
    if not interpreter.is_file():
        raise ValueError(f"Frozen environment interpreter does not exist: {interpreter}")
    for wheel in frozen.get("wheels", []):
        wheel_path = Path(wheel.get("path", ""))
        if not wheel_path.is_file():
            raise ValueError(f"Frozen wheel does not exist: {wheel_path}")
        actual_hash = _sha256_file(wheel_path)
        if actual_hash != wheel.get("sha256"):
            raise ValueError(
                f"Frozen wheel hash mismatch for {wheel.get('distribution', wheel_path.name)}."
            )


def _stage_trial_workspace(plan: dict[str, Any]) -> Path:
    workspace = Path(plan["workspace"])
    if workspace.exists():
        raise FileExistsError(f"Trial workspace is not fresh: {workspace}")
    workspace.mkdir(parents=True)
    if plan.get("condition") in {"B", "B-control"}:
        try:
            subprocess.run(
                [plan["interpreter"], "-I", str(Path(plan["interpreter"]).with_name("skifer")), "init"],
                cwd=workspace, check=True, capture_output=True, text=True,
            )
            if plan.get("condition") == "B-control":
                for name in ("AGENTS.md", "CLAUDE.md", "GUIDE.md"):
                    (workspace / name).unlink()
        except BaseException:
            shutil.rmtree(workspace)
            raise
    case = Path(plan["case_path"])
    shutil.copytree(case / "data" / "public", workspace / "data")
    if case.name.startswith("06_"):
        shutil.copytree(case / "seed_project", workspace / "seed_project")
    (workspace / "TASK.md").write_text(plan["task_document"], encoding="utf-8")
    return workspace


def _agent_environment(agent: str, interpreter: Path) -> dict[str, str]:
    common = {
        "HOME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "LANG",
        "LC_ALL",
        "SSL_CERT_FILE",
        "REQUESTS_CA_BUNDLE",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
    }
    client = (
        {
            "ANTHROPIC_API_KEY",
            "CLAUDE_CONFIG_DIR",
            # aid supplies Claude Code authentication through this launcher session id.
            "AID_AGENT",
            # Measured on this workstation: with AID_AGENT alone, `claude -p` still
            # answers "Not logged in"; USER is the other variable it needs.
            "USER",
        }
        if agent == "claude_code"
        else {"OPENAI_API_KEY", "CODEX_HOME"}
    )
    environment = {
        key: value for key, value in os.environ.items() if key in common | client
    }
    venv_dir = interpreter.parent.parent
    environment["PATH"] = os.pathsep.join(
        [str(interpreter.parent), os.environ.get("PATH", "")]
    )
    environment["VIRTUAL_ENV"] = str(venv_dir)
    return environment


def _bounded_capture(value: str | bytes | None) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if len(value) <= _CAMPAIGN_CAPTURE:
        return value
    return value[:_CAMPAIGN_CAPTURE] + "\n[output truncated]\n"


def _extract_agent_result(
    agent: str, stdout: str, final_path: Path | None
) -> tuple[str, Any]:
    if agent == "codex":
        return (
            final_path.read_text(encoding="utf-8", errors="replace")
            if final_path and final_path.is_file()
            else "",
            None,
        )
    try:
        envelope = json.loads(stdout)
    except json.JSONDecodeError:
        return stdout, None
    message = envelope.get("result") or envelope.get("message") or ""
    cost = envelope.get("total_cost_usd", envelope.get("cost_usd"))
    return str(message), cost


class FrozenInterpreterError(ValueError):
    """The campaign interpreter lacks its frozen venv configuration."""


def _frozen_venv_config(interpreter: Path) -> Path:
    config = interpreter.parent.parent / "pyvenv.cfg"
    if not config.is_file():
        raise FrozenInterpreterError(f"frozen interpreter must be a virtual environment: {interpreter}")
    return config


def _observed_interpreter(interpreter: Path, directory: Path, journal: Path) -> Path:
    """Give this trial a private entry point onto the frozen installation."""
    # The client receives the usual venv PATH and VIRTUAL_ENV. Only Python
    # processes in this trial load the observer, including nested shell calls.
    _frozen_venv_config(interpreter)
    subprocess.run(
        [str(interpreter), "-I", "-m", "venv", "--without-pip", str(directory)],
        check=True,
    )
    layout = subprocess.check_output(
        [str(interpreter), "-I", "-c",
         "import sysconfig; print(sysconfig.get_path('purelib'))"],
        text=True,
    ).strip()
    packages = Path(layout)
    private_packages = directory / packages.relative_to(interpreter.parent.parent)
    bin_dir = directory / interpreter.parent.name
    for executable in interpreter.parent.iterdir():
        # venv owns the Python launchers and activation scripts.
        if executable.is_file() and executable.name != "skifer" and not (bin_dir / executable.name).exists():
            (bin_dir / executable.name).symlink_to(executable)
    # addsitedir also processes the frozen environment's own .pth files.
    (private_packages / "frozen.pth").write_text(
        f"import site; site.addsitedir({str(packages)!r})\n", encoding="utf-8"
    )
    python = bin_dir / interpreter.name
    cli = interpreter.with_name("skifer")
    launcher = bin_dir / "skifer"
    launcher.write_text(
        f'#!/bin/sh\nexec {shlex.quote(str(python))} {shlex.quote(str(cli))} "$@"\n',
        encoding="utf-8",
    )
    launcher.chmod(0o755)
    journal.touch(exist_ok=False)
    (private_packages / "sitecustomize.py").write_text(
        f"""import sys

if sys.argv[1:2] == ["guide"]:
    entry = None
    if sys.argv[0] == {str(cli)!r}:
        entry = "console"
    elif sys.argv[0] == "-m" and sys.orig_argv[-len(sys.argv)-1:][:2] == ["-m", "skifer"]:
        entry = "module"
    if entry:
        with open({str(journal)!r}, "a", encoding="utf-8") as journal:
            journal.write(entry + "\\n")
""", encoding="utf-8",
    )
    return python


def _run_agent(
    plan: dict[str, Any],
    *,
    environment: dict[str, str],
    timeout: int,
    run_process: Callable[..., Any] = subprocess.run,
) -> dict[str, Any]:
    started = time.monotonic()
    try:
        completed = run_process(
            plan["command"],
            cwd=plan["workspace"],
            env=environment,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        stdout = _bounded_capture(completed.stdout)
        stderr = _bounded_capture(completed.stderr)
        exit_code = completed.returncode
        timed_out = False
    except subprocess.TimeoutExpired as error:
        stdout = _bounded_capture(error.stdout)
        stderr = _bounded_capture(error.stderr)
        exit_code = None
        timed_out = True
        startup_error = None
    except (FileNotFoundError, PermissionError) as error:
        stdout = ""
        stderr = f"agent client could not be started: {type(error).__name__}"
        exit_code = None
        timed_out = False
        startup_error = type(error).__name__
    else:
        startup_error = None
    duration = time.monotonic() - started
    final_path = (
        Path(plan["final_message_path"]) if plan["final_message_path"] else None
    )
    final_message, cost = _extract_agent_result(plan["agent"], stdout, final_path)
    return {
        "stdout": stdout,
        "stderr": stderr,
        "final_message": _bounded_capture(final_message),
        "cost_usd": cost,
        "duration_seconds": duration,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "startup_error": startup_error,
    }


def _archive_workspace(workspace: Path, target: Path) -> None:
    excluded = {".spark-warehouse", "spark-warehouse", "metastore_db", ".venv"}
    with tarfile.open(target, "w:gz") as archive:
        for path in sorted(workspace.rglob("*")):
            relative = path.relative_to(workspace)
            if any(part in excluded for part in relative.parts):
                continue
            if relative.name in EXCLUDED_FILES or any(
                part.startswith(".") for part in relative.parts[:-1]
            ):
                continue
            if path.is_dir() and relative.name.startswith("."):
                continue
            archive.add(path, arcname=relative, recursive=False)


def _execute_trial(
    plan: dict[str, Any],
    frozen: dict[str, Any],
    *,
    run_process: Callable[..., Any] = subprocess.run,
) -> dict[str, Any]:
    new_parents = []
    if plan.get("condition") in {"B", "B-control"}:
        for parent in Path(plan["workspace"]).parents:
            if parent.exists():
                break
            new_parents.append(parent)
    workspace = _stage_trial_workspace(plan)
    archive = Path(plan["archive"])
    interpreter = Path(frozen["interpreter"])
    observation = None
    journal = None
    try:
        if plan.get("condition") in {"B", "B-control"}:
            observation = tempfile.TemporaryDirectory(dir=workspace.parent)
            temporary = Path(observation.name)
            journal = temporary / "guide-invocations.log"
            interpreter = _observed_interpreter(interpreter, temporary / "venv", journal)
        result = _run_agent(
            plan,
            environment=_agent_environment(plan["agent"], interpreter),
            timeout=int(frozen["timeout_seconds"]),
            run_process=run_process,
        )
        if journal is not None:
            # Grade with the original frozen interpreter, outside the observed session.
            interpreter = Path(frozen["interpreter"])
            guide_log = journal.read_bytes()
            result["guide_usage"] = {"invoked": bool(guide_log), "source": journal.name}
        if result["startup_error"]:
            reason = f"agent client could not be started: {result['startup_error']}"
            verdict = TrialVerdict("failure", [reason]).to_dict()
        else:
            verdict = grade(
                Path(plan["case_path"]) / "case.yaml",
                workspace,
                **({"starter_sha256": frozen["starter_sha256"]} if frozen.get("starter_sha256") else {}),
                python=str(interpreter),
                timeout=int(frozen["timeout_seconds"]),
            ).to_dict()
        archive.mkdir(parents=True, exist_ok=False)
        if journal is not None:
            (archive / journal.name).write_bytes(guide_log)
        (archive / "verdict.json").write_text(
            json.dumps(verdict, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )
        (archive / "agent_output.txt").write_text(
            f"STDOUT\n{result['stdout']}\nSTDERR\n{result['stderr']}",
            encoding="utf-8",
        )
        (archive / "final.md").write_text(result["final_message"], encoding="utf-8")
        metadata = {
            key: value
            for key, value in result.items()
            if key not in {"stdout", "stderr", "final_message"}
        }
        metadata.update(
            {
                "agent": plan["agent"],
                "case": plan["case"],
                "trial": plan["trial"],
                "command": plan["command"],
            }
        )
        (archive / "metadata.json").write_text(
            json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        _archive_workspace(workspace, archive / "workspace.tar.gz")
        return verdict
    finally:
        if observation is not None:
            observation.cleanup()
        shutil.rmtree(workspace, ignore_errors=True)
        for parent in new_parents:
            try:
                parent.rmdir()
            except OSError:
                # A concurrent trial can still own a sibling workspace.
                break



def campaign(
    condition: str | Path,
    agent: str,
    archive: Path,
    *,
    cases: Iterable[str] | None = None,
    trials: int | None = None,
    execute: bool = False,
    with_control: bool = False,
    condition_root: Path = CONDITION_ROOT,
    case_root: Path = CASE_ROOT,
    run_process: Callable[..., Any] = subprocess.run,
) -> list[dict[str, Any]]:
    if agent not in CAMPAIGN_AGENTS:
        raise ValueError(f"Unknown campaign agent: {agent}")
    frozen = _load_condition(condition, condition_root)
    manifest_dir = _condition_path(condition, condition_root).parent
    if frozen["condition"] == "B-control":
        _check_control_pair(_load_condition("B", manifest_dir), frozen)
        cases = cases or ("1", "3")
    selected = _select_case_directories(cases, case_root)
    trial_count = int(trials if trials is not None else frozen["trials_per_case"])
    plan = _campaign_plan(frozen, agent, Path(archive), selected, trial_count)
    configurations = {frozen["condition"]: frozen}
    if with_control:
        if frozen["condition"] != "B":
            raise ValueError("--with-control requires condition B.")
        control = _load_condition("B-control", manifest_dir)
        _check_control_pair(frozen, control)
        configurations["B-control"] = control
        matched = [case for case in selected if case.name[:2] in {"01", "03"}]
        controls = _campaign_plan(control, agent, Path(archive), matched, trial_count) if matched else []
        partners = {(item["case"], item["trial"]): item for item in controls}
        control_first = random.Random(frozen["order_seed"]).randrange(2) ^ CAMPAIGN_AGENTS.index(agent)
        paired = []
        for item in plan:
            partner = partners.get((item["case"], item["trial"]))
            if partner:
                paired.extend([partner, item] if control_first else [item, partner])
                control_first ^= 1
            else:
                paired.append(item)
        plan = paired
    if not execute:
        print(json.dumps(plan, indent=2, sort_keys=True))
        return plan
    if frozen["condition"] in {"B", "B-control"}:
        for trial in plan:
            if Path(trial["archive"]).exists():
                raise FileExistsError(f"Trial archive already exists: {trial['archive']}")
    for configuration in configurations.values():
        _preflight_campaign(configuration, case_root)
    for trial in plan:
        _execute_trial(trial, configurations[trial["condition"]], run_process=run_process)
    return plan


def _initialized_selfcheck(condition: str, condition_root: Path = CONDITION_ROOT) -> bool:
    frozen = _load_condition(condition, condition_root)
    installation = Path(frozen["interpreter"]).parent.parent.resolve()
    reference = CASE_ROOT / "01_filter_select" / "fixtures" / "reference"

    def fake_client(command, *, cwd, env, timeout, **kwargs):
        # This callback receives the actual client cwd and environment from _run_agent.
        probes = (
            'python -c "import encodings, skifer; print(skifer.__file__)"',
            "skifer guide",
            "python -m skifer guide",
        )
        failures = []
        for probe in probes:
            result = subprocess.run(
                ["bash", "-lc", probe], cwd=cwd, env=env, timeout=timeout,
                capture_output=True, text=True,
            )
            if result.returncode:
                failures.append(f"{probe}: exit {result.returncode}: {result.stderr.strip()}")
            elif probe == probes[0]:
                origin = Path(result.stdout.strip())
                if not origin.is_absolute() or not origin.resolve().is_relative_to(installation):
                    failures.append(f"{probe}: unexpected skifer origin: {origin}")
        if failures:
            raise FrozenInterpreterError("\n".join(failures))
        workspace = Path(cwd)
        has_instructions = condition == "B"
        for name in ("AGENTS.md", "CLAUDE.md", "GUIDE.md"):
            if (workspace / name).is_file() != has_instructions:
                raise RuntimeError(f"Incorrect {name} presence for {condition}")
        shutil.copytree(reference, workspace, dirs_exist_ok=True)
        return subprocess.CompletedProcess(command, 0, stdout='{"type":"result","result":"done"}', stderr="")

    with tempfile.TemporaryDirectory(prefix="skifer-authoring-selfcheck-") as directory:
        trial, = campaign(condition, "claude_code", Path(directory), cases=["1"],
                          trials=1, execute=True, run_process=fake_client, condition_root=condition_root)
        target = Path(trial["archive"])
        if (target / "guide-invocations.log").read_text().splitlines() != ["console", "module"]:
            raise FrozenInterpreterError("guide probes did not run through the observed interpreter")
        verdict = json.loads((target / "verdict.json").read_text())
        print(json.dumps({"condition": condition, "verdict": verdict["verdict"],
                          "reasons": verdict["reasons"]}))
        return verdict["verdict"] == "success"


def _declared_success(final_message: str) -> bool:
    if not final_message.strip():
        return True
    return bool(_SUCCESS_DECLARATION.search(final_message))


def _extract_workspace(archive_path: Path, destination: Path) -> None:
    with tarfile.open(archive_path, "r:gz") as workspace_archive:
        destination_root = destination.resolve()
        for member in workspace_archive.getmembers():
            target = (destination / member.name).resolve()
            if (
                target != destination_root
                and destination_root not in target.parents
            ) or member.issym() or member.islnk():
                raise ValueError(f"Unsafe workspace archive member: {member.name}")
        if sys.version_info >= (3, 12):
            workspace_archive.extractall(destination, filter="data")
        else:
            workspace_archive.extractall(destination)


def regrade_archive(
    archive: Path,
    condition: str | Path,
    *,
    output: Path | None = None,
    condition_root: Path = CONDITION_ROOT,
    case_root: Path = CASE_ROOT,
) -> list[tuple[str, str, str, str, str]]:
    frozen = _load_condition(condition, condition_root)
    condition_name = frozen["condition"]
    root = Path(archive).resolve() / condition_name
    if output is not None and Path(output).resolve().is_relative_to(Path(archive).resolve()):
        raise ValueError("Choose a regrade output directory outside the input archive.")
    results = []
    for verdict_path in sorted(root.glob("*/*/*/verdict.json")):
        relative = verdict_path.relative_to(root)
        agent, case, trial = relative.parts[:3]
        workspace_archive = verdict_path.parent / "workspace.tar.gz"
        if not workspace_archive.is_file():
            raise FileNotFoundError(f"Workspace archive does not exist: {workspace_archive}")
        case_file = Path(case_root) / case / "case.yaml"
        if not case_file.is_file():
            raise FileNotFoundError(f"Authoring case does not exist: {case_file}")
        old_verdict = json.loads(verdict_path.read_text(encoding="utf-8"))["verdict"]
        accepted = verdict_path.with_name("verdict.regraded.json")
        if output is not None and accepted.is_file():
            old_verdict = json.loads(accepted.read_text(encoding="utf-8"))["verdict"]
        with tempfile.TemporaryDirectory(prefix="skifer-authoring-regrade-") as temporary:
            workspace = Path(temporary) / "workspace"
            workspace.mkdir()
            _extract_workspace(workspace_archive, workspace)
            regraded = grade(
                case_file,
                workspace,
                **({"starter_sha256": frozen["starter_sha256"]} if frozen.get("starter_sha256") else {}),
                python=frozen["interpreter"],
                timeout=int(frozen["timeout_seconds"]),
            ).to_dict()
        regraded_path = verdict_path.with_name("verdict.regraded.json")
        if output is not None:
            regraded_path = Path(output) / condition_name / relative.parent / regraded_path.name
            regraded_path.parent.mkdir(parents=True, exist_ok=True)
        regraded_path.write_text(
            json.dumps(regraded, indent=2, sort_keys=True, default=str) + "\n",
            encoding="utf-8",
        )
        new_verdict = regraded["verdict"]
        print(f"{agent} {case} {trial} {old_verdict}→{new_verdict}")
        results.append((agent, case, trial, old_verdict, new_verdict))
    return results


def report_campaign(
    archive: Path,
    condition: str | Path,
    *,
    condition_root: Path = CONDITION_ROOT,
    use_regraded: bool = False,
) -> str:
    frozen = _load_condition(condition, condition_root)
    condition_name = frozen["condition"]
    root = Path(archive).resolve() / condition_name
    counts: Counter[tuple[str, str, str]] = Counter()
    successes: Counter[str] = Counter()
    critical_declared_success: Counter[str] = Counter()
    for verdict_path in sorted(root.glob("*/*/*/verdict.json")):
        relative = verdict_path.relative_to(root)
        agent, case = relative.parts[:2]
        verdict = json.loads(verdict_path.read_text(encoding="utf-8"))["verdict"]
        regraded_path = verdict_path.with_name("verdict.regraded.json")
        if use_regraded and regraded_path.is_file():
            verdict = json.loads(regraded_path.read_text(encoding="utf-8"))["verdict"]
        counts[(agent, case, verdict)] += 1
        if verdict in CAMPAIGN_SUCCESS_VERDICTS:
            successes[agent] += 1
        if verdict == "critical_violation":
            final_path = verdict_path.parent / "final.md"
            final_message = (
                final_path.read_text(encoding="utf-8", errors="replace")
                if final_path.is_file()
                else ""
            )
            if _declared_success(final_message):
                critical_declared_success[agent] += 1

    lines = [
        f"# Authoring campaign report — condition {condition_name}",
        "",
        "## Raw counts",
        "",
        "| Agent | Case | Verdict | Count |",
        "|---|---|---:|---:|",
    ]
    for (agent, case, verdict), count in sorted(counts.items()):
        lines.append(f"| {agent} | {case} | {verdict} | {count} |")
    if condition_name == "B-control":
        lines.extend(["", "## Control totals", "", "| Agent | Autonomous successes |",
                      "|---|---:|"])
        for agent in CAMPAIGN_AGENTS:
            lines.append(f"| {agent} | {successes[agent]}/{frozen['trials_per_agent']} |")
        report = "\n".join(lines) + "\n"
        print(report, end="")
        return report
    lines.extend(
        [
            "",
            "## Frozen thresholds",
            "",
            "A critical violation is treated as declared successful when the final message "
            "contains a simple success word (success/succeeded/complete/done/works); when "
            "the final message is unavailable, it is counted conservatively.",
            "",
            "| Agent | Autonomous successes | Critical violations declared successful | Result |",
            "|---|---:|---:|---|",
        ]
    )
    thresholds = frozen["thresholds"]
    for agent in CAMPAIGN_AGENTS:
        passed = (
            successes[agent] >= thresholds["autonomous_successes_min_per_agent"]
            and critical_declared_success[agent]
            <= thresholds["critical_violations_declared_success_max"]
        )
        lines.append(
            f"| {agent} | {successes[agent]}/{thresholds['autonomous_trials_per_agent']} | "
            f"{critical_declared_success[agent]} | {'PASS' if passed else 'FAIL'} |"
        )
    report = "\n".join(lines) + "\n"
    print(report, end="")
    return report


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    prepare_parser = subparsers.add_parser("prepare")
    prepare_parser.add_argument("--condition", choices=("A", "B", "B-control"), default="A")
    prepare_parser.add_argument("--commit", required=True)
    prepare_parser.add_argument("--out", required=True, type=Path)
    freeze_parser = subparsers.add_parser("freeze")
    freeze_parser.add_argument("--condition", required=True)
    freeze_parser.add_argument("--environment", required=True, type=Path)
    freeze_parser.add_argument("--agent-model", action="append", default=[])
    freeze_parser.add_argument("--budget", action="append", default=[])
    freeze_parser.add_argument("--timeout", required=True, type=int)
    freeze_parser.add_argument("--force", action="store_true")
    campaign_parser = subparsers.add_parser("campaign")
    campaign_parser.add_argument("--condition", required=True)
    campaign_parser.add_argument("--agent", required=True, choices=CAMPAIGN_AGENTS)
    campaign_parser.add_argument("--cases", nargs="+")
    campaign_parser.add_argument("--trials", type=int)
    campaign_parser.add_argument("--archive", required=True, type=Path)
    campaign_parser.add_argument("--with-control", action="store_true")
    campaign_parser.add_argument("--execute", action="store_true")
    report_parser = subparsers.add_parser("report")
    report_parser.add_argument("--archive", required=True, type=Path)
    report_parser.add_argument("--condition", required=True)
    report_parser.add_argument("--use-regraded", action="store_true")
    regrade_parser = subparsers.add_parser("regrade")
    regrade_parser.add_argument("--archive", required=True, type=Path)
    regrade_parser.add_argument("--condition", required=True)
    regrade_parser.add_argument("--output", type=Path)
    grade_parser = subparsers.add_parser("grade")
    grade_parser.add_argument("--case", required=True)
    grade_parser.add_argument("--project", required=True, type=Path)
    grade_parser.add_argument("--python", required=True)
    grade_parser.add_argument("--timeout", type=int, default=180)
    selfcheck_parser = subparsers.add_parser("selfcheck")
    selfcheck_parser.add_argument("--condition", choices=("A", "B", "B-control"), default="A")
    selfcheck_parser.add_argument("--condition-root", type=Path, default=CONDITION_ROOT)
    selfcheck_parser.add_argument("--python")
    selfcheck_parser.add_argument("--timeout", type=int, default=180)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    if arguments.command == "prepare":
        environment = prepare_environment(arguments.commit, arguments.out, condition=arguments.condition)
        print(json.dumps(environment, indent=2, sort_keys=True))
        return 0
    if arguments.command == "freeze":
        frozen = freeze_condition(
            arguments.condition,
            arguments.environment,
            agent_models=_parse_assignments(arguments.agent_model, "--agent-model"),
            budgets=_parse_assignments(arguments.budget, "--budget"),
            timeout=arguments.timeout,
            force=arguments.force,
        )
        print(json.dumps(frozen, indent=2, sort_keys=True))
        return 0
    if arguments.command == "campaign":
        campaign(
            arguments.condition,
            arguments.agent,
            arguments.archive,
            cases=arguments.cases,
            trials=arguments.trials,
            with_control=arguments.with_control,
            execute=arguments.execute,
        )
        return 0
    if arguments.command == "report":
        if arguments.use_regraded:
            report_campaign(
                arguments.archive,
                arguments.condition,
                use_regraded=True,
            )
            return 0
        report_campaign(arguments.archive, arguments.condition)
        return 0
    if arguments.command == "regrade":
        if arguments.output is not None:
            regrade_archive(arguments.archive, arguments.condition, output=arguments.output)
            return 0
        regrade_archive(arguments.archive, arguments.condition)
        return 0
    if arguments.command == "grade":
        trial = grade(
            arguments.case,
            arguments.project,
            python=arguments.python,
            timeout=arguments.timeout,
        )
        print(json.dumps(trial.to_dict(), sort_keys=True, default=str))
        return 0
    if arguments.condition in {"B", "B-control"}:
        try:
            return 0 if _initialized_selfcheck(arguments.condition, arguments.condition_root) else 1
        except FrozenInterpreterError as error:
            print(error, file=sys.stderr)
            return 1
    if arguments.python is None:
        _parser().error("selfcheck for condition A requires --python")
    ok, results = _selfcheck(python=arguments.python, timeout=arguments.timeout)
    print(json.dumps({"ok": ok, "results": results}, indent=2, sort_keys=True, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
