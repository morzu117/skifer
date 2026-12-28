from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import replace
import json
from pathlib import Path
import subprocess

import pytest
import yaml

import skifer.project_lint as project_lint
from skifer.cli import run_lint
from skifer.project_init import MANIFEST, init_project
from skifer.project_lint import lint_project


def _project(tmp_path: Path, config: str = "environments: {}\n") -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "config.yaml").write_text(config, encoding="utf-8")
    return tmp_path


def _write(path: Path, source: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    return path


def _codes(report) -> list[str]:
    return [diagnostic.code for diagnostic in report.diagnostics]


@pytest.fixture
def initialised_config(tmp_path):
    init_project(tmp_path)
    return yaml.safe_load((tmp_path / "config.yaml").read_text())


def test_lint_warns_when_an_initialised_provider_is_removed(tmp_path, initialised_config):
    del initialised_config["providers"]["spark"]
    _write(tmp_path / "config.yaml", yaml.safe_dump(initialised_config))
    report = lint_project(tmp_path)
    warning, = (item for item in report.diagnostics if item.code == "config.provider_removed")
    assert report.exit_code == 0
    assert (warning.severity, warning.file, warning.location) == ("warning", "config.yaml", "providers.spark")
    assert "spark" in warning.message
    assert "Restore" in warning.remedy and "skifer init --update" in warning.remedy
    assert "conflict" in warning.remedy


def test_lint_does_not_warn_on_an_added_provider(tmp_path, initialised_config):
    initialised_config["providers"]["extra"] = initialised_config["providers"]["duckdb"]
    _write(tmp_path / "config.yaml", yaml.safe_dump(initialised_config))
    assert "config.provider_removed" not in _codes(lint_project(tmp_path))


def test_old_manifest_without_providers_is_silent(tmp_path, initialised_config):
    manifest = tmp_path / MANIFEST
    state = json.loads(manifest.read_bytes())
    del state["providers"]
    _write(manifest, json.dumps(state))
    del initialised_config["providers"]["spark"]
    _write(tmp_path / "config.yaml", yaml.safe_dump(initialised_config))
    assert "config.provider_removed" not in _codes(lint_project(tmp_path))


def test_lint_from_nested_scripts_layout(tmp_path, monkeypatch, capsys):
    root = _project(tmp_path)
    _write(
        root / "scripts" / "silver" / "x.yaml",
        """\
tables:
  - name: raw.orders
    alias: orders
where:
  - "amount:sql:amount > 0"
""",
    )
    _write(
        root / "rules" / "r.py",
        """\
from skifer import RuleRegistry
from pyspark.sql import functions as F

@RuleRegistry.register_rule()
def raw_amount(df):
    return {"amount_2": F.expr("amount * 2")}
""",
    )
    monkeypatch.chdir(root / "scripts" / "silver")

    exit_code = run_lint(argparse.Namespace(root=None, json=False))

    output = capsys.readouterr().out
    assert exit_code == 1
    assert "scripts/silver/x.yaml" in output
    assert "rules/r.py" in output
    assert str(root) not in output


def test_sql_magic_has_cell_location(tmp_path):
    root = _project(tmp_path)
    notebook = {
        "cells": [
            {"cell_type": "markdown", "source": ["SELECT ignored"]},
            {
                "cell_type": "code",
                "source": ["value = 1\n"],
                "outputs": [{"output_type": "stream", "text": ["SELECT ignored\n"]}],
            },
            {"cell_type": "code", "source": ["print(value)\n"], "outputs": []},
            {"cell_type": "code", "source": ["%%sql\n", "SELECT 1\n"], "outputs": []},
        ]
    }
    _write(root / "notebooks" / "query.ipynb", json.dumps(notebook))
    _write(
        root / "notebooks" / "export.py",
        """\
# Databricks notebook source
value = 1
# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT 1
""",
    )

    report = lint_project(root)
    sql_cells = [
        diagnostic
        for diagnostic in report.diagnostics
        if diagnostic.code == "notebook.sql_cell"
    ]

    assert [(item.file, item.location) for item in sql_cells] == [
        ("notebooks/export.py", "cell 2, line 4"),
        ("notebooks/query.ipynb", "cell 3, line 1"),
    ]


def test_lint_never_imports_project(tmp_path):
    root = _project(tmp_path)
    sentinel = root / "imported"
    _write(
        root / "rules" / "boom.py",
        f"""\
from pathlib import Path
from skifer import RuleRegistry

Path({str(sentinel)!r}).write_text("ran")
raise RuntimeError("imported")

@RuleRegistry.register_rule()
def safe(df):
    return {{"copy": df["source"]}}
""",
    )

    lint_project(root)

    assert not sentinel.exists()
    source = (Path(__file__).parents[1] / "src/skifer/project_lint.py").read_text(
        encoding="utf-8"
    )
    for forbidden in ("importlib", "exec(", "eval(", "__import__", "pyspark"):
        assert forbidden not in source


def test_legacy_project_gets_strict_inventory(tmp_path):
    root = _project(
        tmp_path,
        """\
environments:
  dev:
    allow_raw_sql: true
""",
    )
    _write(
        root / "scripts" / "legacy.yaml",
        """\
tables:
  - name: raw.orders
    alias: orders
    filter:
      - "amount:sql:amount > 0"
select_final:
  - source: amount
    target: amount_2
    ops: ["expr:amount * 2"]
observability:
  custom_checks:
    - name: positive
      sql: "SELECT COUNT(*) FROM {table} WHERE amount < 0"
""",
    )
    _write(
        root / "rules" / "legacy.py",
        """\
from skifer import RuleRegistry
from pyspark.sql import functions as F

@RuleRegistry.register_rule()
def raw_amount(df):
    return {"amount_2": F.expr("amount * 2")}
""",
    )

    report = lint_project(root)

    assert report.exit_code == 1
    assert _codes(report).count("authoring.raw_sql") == 3
    assert _codes(report).count("rule.raw_sql") == 1


def test_semantic_sql_ignored_only_in_semantic_document(tmp_path):
    root = _project(tmp_path)
    _write(
        root / "semantic_models" / "m.yaml",
        """\
models:
  - key: sales
    table: gold.sales
    dimensions: []
    metrics:
      - name: revenue
        sql: "SUM(amount)"
        aggregate: sum
""",
    )
    _write(
        root / "scripts" / "pipeline.yaml",
        """\
tables:
  - name: raw.orders
observability:
  custom_checks:
    - name: legacy
      sql: "SELECT COUNT(*) FROM {table}"
""",
    )

    report = lint_project(root)
    authoring = [
        diagnostic
        for diagnostic in report.diagnostics
        if diagnostic.code == "authoring.raw_sql"
    ]

    assert len(authoring) == 1
    assert authoring[0].file == "scripts/pipeline.yaml"


def test_semantic_catalog_marks_listed_document(tmp_path):
    root = _project(tmp_path)
    _write(
        root / "semantic_models" / "semantic_catalog.yaml",
        "models:\n  - key: sales\n    file: sales.yaml\n",
    )
    _write(
        root / "semantic_models" / "sales.yaml",
        "sql: SUM(amount)\ntables:\n  - semantic_only\n",
    )

    report = lint_project(root)

    assert not any(
        diagnostic.file == "semantic_models/sales.yaml"
        for diagnostic in report.diagnostics
    )


def test_tracked_dotenv_is_reported(tmp_path):
    root = _project(tmp_path)
    _write(root / ".env", "SKIFER_PROVIDER=x\n")
    _write(root / ".env.template", "SKIFER_PROVIDER=\n")
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(
        ["git", "-C", str(root), "add", "config.yaml", ".env", ".env.template"],
        check=True,
    )

    report = lint_project(root)

    assert "secrets.tracked_dotenv" in _codes(report)
    providers = [item for item in report.diagnostics if item.code == "provider.committed"]
    assert [(item.file, item.location) for item in providers] == [
        (".env", "line 1")
    ]


def test_non_git_project_is_info_and_exit_zero(tmp_path):
    root = _project(tmp_path)

    report = lint_project(root)

    assert report.exit_code == 0
    assert [(item.code, item.severity) for item in report.diagnostics] == [
        ("lint.needs_destination", "info")
    ]
    assert "git not available" in report.diagnostics[0].message


def test_exit_codes_and_stable_json(tmp_path, capsys):
    clean = _project(tmp_path / "clean")
    invalid = _project(tmp_path / "invalid")
    _write(invalid / "bad.yaml", "tables: [\n")

    assert run_lint(argparse.Namespace(root=str(clean), json=True)) == 0
    payload = json.loads(capsys.readouterr().out)
    assert list(payload) == ["root", "diagnostics", "summary"]
    assert list(payload["summary"]) == ["error", "warning", "info"]
    _write(invalid / "z.py", 'engine.spark.table("gold.orders")\n')
    _write(invalid / "a.py", 'cursor.execute("SELECT 1")\n')
    assert run_lint(argparse.Namespace(root=str(invalid), json=True)) == 1
    invalid_payload = json.loads(capsys.readouterr().out)
    assert "lint.invalid_pipeline" in {
        item["code"] for item in invalid_payload["diagnostics"]
    }
    assert invalid_payload["summary"] == dict(
        Counter(item["severity"] for item in invalid_payload["diagnostics"])
    )
    positions = [
        (item["file"], int(item["location"].rsplit(" ", 1)[-1]))
        for item in invalid_payload["diagnostics"]
        if item["location"].startswith("line ")
    ]
    assert positions == sorted(positions)
    assert run_lint(
        argparse.Namespace(root=str(tmp_path / "missing"), json=False)
    ) == 2


def test_portability_warning_does_not_fail_lint(tmp_path):
    root = _project(tmp_path)
    _write(root / "read.py", 'rows = engine.spark.table("gold.orders")\n')

    report = lint_project(root)

    warning = next(
        item for item in report.diagnostics if item.code == "portability.spark_table"
    )
    assert warning.severity == "warning"
    assert report.exit_code == 0


def test_script_sql_and_portability_codes_are_distinct(tmp_path):
    root = _project(tmp_path)
    _write(
        root / "script.py",
        """\
cursor.execute("SELECT 1")
engine.spark.sql("SELECT 2")
engine._build_fqn("gold", "orders")
name = f"{engine.db}.{engine.get_target_schema('gold')}.orders"
""",
    )

    report = lint_project(root)

    assert _codes(report).count("script.raw_sql") == 2
    assert "portability.private_api" in _codes(report)
    assert "portability.fqn_rebuilt" in _codes(report)


def test_partial_is_resolved_and_diagnostic_points_to_partial_file(tmp_path):
    root = _project(tmp_path)
    _write(
        root / "scripts" / "parent.yaml",
        """\
partials:
  - alias: prepared
    path: partials/prepared.yaml
tables:
  - name: raw.orders
    alias: orders
""",
    )
    _write(
        root / "scripts" / "partials" / "prepared.yaml",
        """\
tables:
  - name: raw.lines
select_final:
  - source: amount
    target: amount_2
    ops: ["expr:amount * 2"]
""",
    )

    report = lint_project(root)
    authoring = [item for item in report.diagnostics if item.code == "authoring.raw_sql"]

    assert len(authoring) == 1
    assert authoring[0].file == "scripts/partials/prepared.yaml"
    assert authoring[0].location == "select_final[0].ops[0]"


def test_partial_localization_does_not_depend_on_message_format(tmp_path, monkeypatch):
    root = _project(tmp_path)
    _write(
        root / "parent.yaml",
        "partials:\n  - alias: child\n    path: child.yaml\n",
    )
    _write(
        root / "child.yaml",
        'tables:\n  - name: raw.lines\nwhere:\n  - "amount:sql:amount > 0"\n',
    )
    original = project_lint.check_authoring

    def changed_message(*args, **kwargs):
        return tuple(
            replace(issue, message="message format changed")
            for issue in original(*args, **kwargs)
        )

    monkeypatch.setattr(project_lint, "check_authoring", changed_message)

    diagnostic = next(
        item for item in lint_project(root).diagnostics if item.code == "authoring.raw_sql"
    )

    assert diagnostic.file == "child.yaml"
    assert diagnostic.location == "where[0]"
    assert diagnostic.message == "message format changed"


@pytest.mark.parametrize("exception", [KeyError("missing"), AttributeError("broken")])
def test_pipeline_loader_exception_is_diagnostic_and_lint_continues(
    tmp_path, monkeypatch, exception
):
    root = _project(tmp_path)
    broken = _write(root / "broken.yaml", "tables:\n  - name: raw.broken\n")
    _write(
        root / "other.yaml",
        'tables:\n  - name: raw.other\nwhere:\n  - "amount:sql:amount > 0"\n',
    )
    original = project_lint.load_schema

    def failing_loader(path, **kwargs):
        if Path(path) == broken:
            raise exception
        return original(path, **kwargs)

    monkeypatch.setattr(project_lint, "load_schema", failing_loader)

    report = lint_project(root)

    invalid = next(item for item in report.diagnostics if item.file == "broken.yaml")
    assert invalid.code == "lint.invalid_pipeline"
    assert type(exception).__name__ in invalid.message
    assert "authoring.raw_sql" in _codes(report)
    assert report.exit_code == 1


def test_pipeline_policy_exception_is_diagnostic_and_lint_continues(
    tmp_path, monkeypatch
):
    root = _project(tmp_path)
    broken = _write(root / "broken.yaml", "tables:\n  - name: raw.broken\n")
    _write(
        root / "other.yaml",
        'tables:\n  - name: raw.other\nwhere:\n  - "amount:sql:amount > 0"\n',
    )
    original = project_lint.check_authoring

    def failing_policy(schema, *, source=None):
        if source == broken:
            raise RuntimeError("policy failed")
        return original(schema, source=source)

    monkeypatch.setattr(project_lint, "check_authoring", failing_policy)

    report = lint_project(root)

    invalid = next(item for item in report.diagnostics if item.file == "broken.yaml")
    assert invalid.code == "lint.invalid_pipeline"
    assert "RuntimeError" in invalid.message
    assert "authoring.raw_sql" in _codes(report)
    assert report.exit_code == 1


def test_python_analysis_exception_is_diagnostic_and_lint_continues(
    tmp_path, monkeypatch
):
    root = _project(tmp_path)
    broken = _write(root / "broken.py", "value = 1\n")
    _write(root / "other.py", 'cursor.execute("SELECT 1")\n')
    original = project_lint.analyze_rule_file

    def failing_analysis(path, **kwargs):
        if Path(path) == broken:
            raise LookupError("analysis failed")
        return original(path, **kwargs)

    monkeypatch.setattr(project_lint, "analyze_rule_file", failing_analysis)

    report = lint_project(root)

    invalid = next(item for item in report.diagnostics if item.file == "broken.py")
    assert invalid.code == "rule.unverifiable"
    assert "LookupError" in invalid.message
    assert "script.raw_sql" in _codes(report)
    assert report.exit_code == 1


@pytest.mark.parametrize(
    ("source", "exception_name"),
    [("{not-json", "JSONDecodeError"), ("[]", "TypeError")],
)
def test_invalid_notebook_json_is_diagnostic(tmp_path, source, exception_name):
    root = _project(tmp_path)
    _write(root / "broken.ipynb", source)

    report = lint_project(root)

    diagnostic = next(item for item in report.diagnostics if item.file == "broken.ipynb")
    assert diagnostic.code == "rule.unverifiable"
    assert exception_name in diagnostic.message
    assert report.exit_code == 1


def test_lint_flags_author_sql_in_project_python(tmp_path):
    root = _project(tmp_path)
    _write(root / "run.py", 'query = "SELECT * FROM orders"\nspark.sql(query)\n')
    _write(root / "pipeline.py", 'df.filter("amount > 0")\ndf.where(f"amount > {limit}")\n')
    _write(
        root / "helpers" / "orders.py",
        'raise RuntimeError("lint imported the helper")\n\nQUERY = "SELECT id FROM orders"\n',
    )
    report = lint_project(root)
    assert report.exit_code == 1
    assert [(d.file, d.location, d.severity) for d in report.diagnostics
            if d.code == "script.raw_sql"] == [
        ("helpers/orders.py", "line 3", "error"),
        ("pipeline.py", "line 1", "error"),
        ("pipeline.py", "line 2", "error"),
        ("run.py", "line 1", "error"),
    ]


@pytest.mark.parametrize("source", [
    '"SELECT id FROM orders"',
    'class Example:\n    "SELECT id FROM orders"',
    'def example():\n    "SELECT id FROM orders"',
    'async def example():\n    "SELECT id FROM orders"',
    'message = "Create silver.filtered_orders using the installed Skifer runtime."',
    'message = "Create the output"',
    'message = "create the output"',
    'message = "Select the config values from cache"',
    'message = "Update completed"',
    'message = "Delete failed: retry"',
    'message = "With care"',
    'message = "select the rows"',
    'message = "Update notes"',
    'df.where(df.amount > 0)\nfilter("amount > 0", items)',
])
def test_lint_ignores_docstrings_and_prose(tmp_path, source):
    _write(_project(tmp_path) / "helper.py", source)
    assert "script.raw_sql" not in _codes(lint_project(tmp_path))


@pytest.mark.parametrize("statement", [
    "select a from t",
    "delete from orders",
    "merge into orders using updates",
    "create or replace temp view orders as select 1",
    "drop table orders",
    "alter table orders add amount int",
    "truncate table orders",
    "Select the config values from cache.",
])
def test_statement_pattern_requires_a_sql_clue(tmp_path, statement):
    _write(_project(tmp_path) / "helper.py", f"query = {statement!r}")
    assert "script.raw_sql" not in _codes(lint_project(tmp_path))


@pytest.mark.parametrize("statement", [
    "select * from t",
    "select a, b from t",
    "select t.id from t",
    "select a from t;",
    "select a from t WHERE active",
    "select a from t JOIN u on true",
    "select a from t GROUP BY a",
    "insert INTO t values 1",
    "insert into t VALUES 1",
    "update t SET a = 1",
    "SELECT a FROM t",
    "delete from t where id = 1",
    "with x as (select 1) select * from x",
    "CREATE TABLE x AS SELECT 1",
    "-- comment\n /* next */ SELECT * FROM orders",
    "WITH orders AS (SELECT 1) SELECT * FROM orders",
    "insert into orders values (1)",
    "update orders set amount = 0",
    "DELETE from orders",
    "MERGE into orders using updates",
    "CREATE or replace temp view orders as select 1",
    "DROP table orders",
    "ALTER table orders add amount int",
    "TRUNCATE table orders",
])
def test_script_sql_uses_environment_waiver(tmp_path, statement):
    root = _project(tmp_path, "default_env: DEV\nenvironments:\n  dev:\n    allow_raw_sql: true\n")
    _write(root / "helper.py", f"query = {statement!r}")
    report = lint_project(root)
    assert report.exit_code == 0
    assert [d.severity for d in report.diagnostics if d.code == "script.raw_sql"] == ["warning"]


@pytest.mark.parametrize("expression", [
    '"SELECT a FROM " + table',
    '"SELECT " + col + " FROM t"',
    'df.filter("amount > " + str(x))',
    'df.where(column + " > 0")',
    'b"SELECT a FROM t"',
])
def test_script_sql_string_expressions(tmp_path, expression):
    _write(_project(tmp_path) / "helper.py", f"result = {expression}")
    assert _codes(lint_project(tmp_path)).count("script.raw_sql") == 1


def test_registered_rule_keeps_its_own_sql_diagnostic(tmp_path):
    root = _project(tmp_path)
    _write(root / "rules.py", """\
from skifer import RuleRegistry

@RuleRegistry.register_rule()
def bad(df):
    return df.where("amount > 0")
""")
    codes = _codes(lint_project(root))
    assert "rule.raw_sql" in codes
    assert "script.raw_sql" not in codes


def test_new_project_has_no_script_raw_sql(tmp_path):
    init_project(tmp_path)
    assert "script.raw_sql" not in _codes(lint_project(tmp_path))


@pytest.mark.parametrize(
    "root",
    sorted(path.parent for path in (Path(__file__).parents[1] / "examples").glob("*/config.yaml")),
    ids=lambda root: root.name,
)
def test_example_project_has_no_script_raw_sql(root, capsys):
    assert run_lint(argparse.Namespace(root=str(root), json=True)) in {0, 1}
    report = json.loads(capsys.readouterr().out)
    assert [item for item in report["diagnostics"] if item["code"] == "script.raw_sql"] == []


@pytest.mark.parametrize(("config", "severity"), [
    ("environments: {dev: {allow_raw_sql: true}, prod: {allow_raw_sql: true}}", "warning"),
    ("environments: {dev: {allow_raw_sql: true}, prod: {}}", "error"),
    ("default_env: dev\nenvironments: {dev: {allow_raw_sql: true}, prod: {allow_raw_sql: false}}", "error"),
    ("default_env: prod\nenvironments: {dev: {allow_raw_sql: true}, prod: {allow_raw_sql: false}}", "error"),
    ("environments: {dev: {allow_raw_sql: 'true'}}", "error"),
    ("environments: {}", "error"),
    ("{}", "error"),
])
def test_script_sql_waiver_requires_every_environment(tmp_path, config, severity):
    root = _project(tmp_path, config)
    _write(root / "run.py", 'cursor.execute("SELECT id FROM orders")')
    findings = [d for d in lint_project(root).diagnostics if d.code == "script.raw_sql"]
    assert [d.severity for d in findings] == [severity]


def test_lint_ignores_git_fsmonitor(tmp_path):
    root = _project(tmp_path)
    marker = root / "ran"
    hook = _write(root / "monitor", '#!/bin/sh\ntouch ran\n')
    hook.chmod(0o755)
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "config", "core.fsmonitor", str(hook)], check=True)
    subprocess.run(["git", "-C", str(root), "ls-files"], check=True)
    assert marker.exists(), "control: plain git runs the monitor"
    marker.unlink()
    lint_project(root)
    assert not marker.exists()


def test_lint_never_fetches_missing_sparse_tree(tmp_path):
    root = _project(tmp_path)

    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()

    git("init", "-q")
    _write(root / "excluded" / "data", "data")
    git("add", ".")
    git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "-qm", "base")
    tree = git("rev-parse", "HEAD:excluded")
    try:
        git("sparse-checkout", "set", "--cone", "--sparse-index", "included")
        sparse = git("ls-files", "--sparse")
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 129:
            raise
        pytest.skip("Git lacks sparse-index support")
    if "excluded/" not in sparse.splitlines():
        pytest.skip("Git did not build a sparse index")
    hook = _write(root / "upload", '#!/bin/sh\ntouch ran\nexit 1\n')
    hook.chmod(0o755)
    git("remote", "add", "origin", str(root))
    git("config", "remote.origin.promisor", "true")
    git("config", "remote.origin.uploadpack", str(hook))
    (root / ".git" / "objects" / tree[:2] / tree[2:]).unlink()
    report = lint_project(root)
    assert not (root / "ran").exists()
    assert any(d.location == "git" for d in report.diagnostics)
