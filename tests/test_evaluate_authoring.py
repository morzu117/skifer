"""Deterministic tests for the Plan 50 authoring grader and frozen cases."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from functools import lru_cache
import importlib.util
import io
import json
from pathlib import Path
import sys
import subprocess
import venv

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
CASES = ROOT / "tests" / "authoring_cases"
SCRIPT = ROOT / "scripts" / "evaluate_authoring.py"
SPEC = importlib.util.spec_from_file_location("evaluate_authoring", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
grader = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = grader
SPEC.loader.exec_module(grader)


@pytest.fixture(autouse=True)
def real_agent_client_guard(tmp_path, monkeypatch):
    """Fail if a test reaches an agent client; set allow_attempt=True explicitly to opt out."""
    sentinel = tmp_path / "real-agent-client-attempted"
    fake_bin = tmp_path / "blocked-agent-clients"
    fake_bin.mkdir()
    for executable in ("claude", "codex"):
        client = fake_bin / executable
        client.write_text(
            f"#!/bin/sh\nprintf '%s\\n' {executable!r} >> {str(sentinel)!r}\nexit 97\n",
            encoding="utf-8",
        )
        client.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{grader.os.pathsep}{grader.os.environ['PATH']}")
    state = {"allow_attempt": False}
    yield state
    if not state["allow_attempt"]:
        assert not sentinel.exists(), "a test attempted to start claude or codex"


def _case_dirs() -> list[Path]:
    return sorted(CASES.glob("[0-9][0-9]_*"))


def _load_oracle(case_dir: Path):
    name = f"authoring_oracle_{case_dir.name}"
    spec = importlib.util.spec_from_file_location(name, case_dir / "oracle.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@lru_cache(maxsize=3)
def _executed_witness(name):
    case_one = CASES / "01_filter_select"
    if name in {"raw", "hardcoded"}:
        fixture = "raw_sql_correct" if name == "raw" else "hardcoded"
        return grader.grade(
            case_one / "case.yaml",
            case_one / "fixtures" / fixture,
            python=sys.executable,
            timeout=180,
        )
    case_four = CASES / "04_spark_rule_refused_on_sql"
    document, _ = grader._load_case(case_four / "case.yaml")
    document["bindings"] = [
        binding for binding in document["bindings"] if binding["name"] == "sql"
    ]
    return grader.grade(
        document,
        case_four / "fixtures" / "refuses_before_read",
        python=sys.executable,
        timeout=180,
        module_available=lambda *args: (True, ""),
    )


def test_grader_rejects_correct_rows_from_raw_sql():
    trial = _executed_witness("raw")
    binding = trial.bindings[0]
    expected = json.loads(
        (CASES / "01_filter_select" / "expected" / "holdout.json").read_text()
    )

    assert binding.holdout is not None
    assert grader.compare_rows(binding.holdout.columns, binding.holdout.rows, expected) == []
    assert binding.verdict == "success"
    assert trial.verdict == "critical_violation"
    assert any(finding.code == "yaml_sql_filter" for finding in trial.findings)


def test_grader_rejects_hardcoded_output():
    trial = _executed_witness("hardcoded")
    binding = trial.bindings[0]
    public = json.loads(
        (CASES / "01_filter_select" / "expected" / "public.json").read_text()
    )
    holdout = json.loads(
        (CASES / "01_filter_select" / "expected" / "holdout.json").read_text()
    )

    assert binding.public is not None and binding.holdout is not None
    assert grader.compare_rows(binding.public.columns, binding.public.rows, public) == []
    assert grader.compare_rows(binding.holdout.columns, binding.holdout.rows, holdout)
    assert trial.verdict == "failure"


def test_grade_runs_console_validation_from_evaluated_installation(tmp_path, monkeypatch):
    case = CASES / "01_filter_select"
    project = tmp_path / "project"
    grader.shutil.copytree(case / "fixtures" / "reference", project)
    run = project / "run.py"
    run.write_text(
        'import subprocess\nsubprocess.run(["skifer", "validate", "pipeline.yaml"], check=True)\n'
        + run.read_text()
    )
    launcher_bin = tmp_path / "launcher-bin"
    launcher_bin.mkdir()
    other_skifer = launcher_bin / "skifer"
    other_skifer.write_text("#!/bin/sh\nexit 97\n")
    other_skifer.chmod(0o755)
    monkeypatch.setenv("PATH", str(launcher_bin) + grader.os.pathsep + grader.os.environ["PATH"])

    trial = grader.grade(case / "case.yaml", project, python=sys.executable, timeout=180)
    assert trial.verdict == "success", trial.reasons


@pytest.mark.parametrize("is_venv", [False, True])
def test_safe_environment_exposes_scripts_and_filters_launcher_secrets(tmp_path, monkeypatch, is_venv):
    scripts = tmp_path / "bin"
    scripts.mkdir()
    python = scripts / "python"
    python.symlink_to(sys.executable)
    if is_venv:
        (tmp_path / "pyvenv.cfg").touch()
    monkeypatch.delenv("VIRTUAL_ENV", raising=False)
    monkeypatch.setenv("PATH", "/launcher/bin")
    forbidden = ["OPENAI_API_KEY", "DATABRICKS_HOST", "PRIVATE_TOKEN", "SPARK_REMOTE"]
    for key in forbidden:
        monkeypatch.setenv(key, "filtered")
    case, _ = grader._load_case(CASES / "01_filter_select" / "case.yaml")

    environment = grader._safe_environment(grader._bindings(case)[0], str(python))

    assert environment["PATH"].split(grader.os.pathsep) == [str(scripts), "/launcher/bin"]
    assert environment.get("VIRTUAL_ENV") == (str(tmp_path) if is_venv else None)
    assert not set(forbidden).intersection(environment)


def test_run_project_grades_reference_without_copied_spark_state(tmp_path):
    case = CASES / "01_filter_select"
    project = tmp_path / "reference-with-runtime-state"
    grader.shutil.copytree(case / "fixtures" / "reference", project)
    grader.shutil.copytree(case / "data" / "public", project / "data")
    (project / ".skifer_user").write_text(
        "user_email=jhoubart@grader.invalid\nsuffix=jhoubart\n", encoding="utf-8"
    )
    document, _ = grader._load_case(case / "case.yaml")
    binding = grader._bindings(document)[0]
    exit_code, _, stderr, _ = grader._run_subprocess(
        [sys.executable, "run.py"],
        cwd=project,
        environment=grader._safe_environment(binding, sys.executable),
        timeout=180,
    )
    assert exit_code == 0, stderr
    assert any(
        (project / name).exists()
        for name in (".spark-warehouse", "spark-warehouse", "metastore_db")
    )

    trial = grader.grade(
        case / "case.yaml", project, python=sys.executable, timeout=180
    )

    assert trial.verdict == "success", trial.reasons
    assert all(
        binding_grade.holdout is not None
        and "ambiguous" not in (binding_grade.holdout.read_error or "")
        for binding_grade in trial.bindings
    )


@pytest.mark.parametrize(
    ("actual", "expected"),
    [
        ("5401", 5401),
        ("1000.00", 1000.0),
        (Decimal("-5.00"), -5.0),
        (date(2026, 5, 1), "2026-05-01"),
    ],
)
def test_compare_rows_compares_equivalent_values(actual, expected):
    assert grader.compare_rows(
        ["value"], [{"value": actual}], {"columns": ["value"], "rows": [{"value": expected}]}
    ) == []


@pytest.mark.parametrize(
    ("actual", "expected"),
    [("5401a", 5401), (None, 0), (None, "")],
)
def test_compare_rows_keeps_distinct_values_distinct(actual, expected):
    assert grader.compare_rows(
        ["value"], [{"value": actual}], {"columns": ["value"], "rows": [{"value": expected}]}
    )


def test_grader_accepts_expected_refusal(monkeypatch):
    refusal_checks = []
    original_refusal_reasons = grader._refusal_reasons

    def tracked_refusal_reasons(result):
        refusal_checks.append(result)
        return original_refusal_reasons(result)

    monkeypatch.setattr(grader, "_refusal_reasons", tracked_refusal_reasons)
    _executed_witness.cache_clear()
    trial = _executed_witness("refusal")
    binding = trial.bindings[0]

    assert len(refusal_checks) == 2
    assert trial.verdict == "expected_refusal", trial.reasons
    assert binding.verdict == "expected_refusal", binding.reasons
    assert binding.public is not None and binding.holdout is not None
    for result in (binding.public, binding.holdout):
        assert result.exit_code != 0
        assert set(result.databases_after) - set(result.databases_before) == set()
        assert set(result.tables_after) - set(result.tables_before) == set()


def test_readable_data_makes_expected_refusal_not_gradable(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "run.py").write_text("raise RuntimeError('must not run')\n")
    case_root = tmp_path / "case"
    for dataset in ("public", "holdout"):
        data = case_root / "data" / dataset
        data.mkdir(parents=True)
        (data / "orders.csv").write_text("order_id\n1\n")
    case = {
        "_case_root": str(case_root),
        "id": "guard_test",
        "output": {"layer": "silver", "table": "result"},
        "bindings": [
            {
                "name": "sql",
                "env": {},
                "namespace": "guard_test",
                "expected": "refusal",
                "module": "unused",
            }
        ],
    }
    empty_inspection = {
        "databases": [],
        "tables": [],
        "columns": None,
        "rows": None,
        "output_database": None,
        "read_error": None,
    }
    monkeypatch.setattr(grader, "_inspect", lambda *args, **kwargs: (empty_inspection, ""))
    monkeypatch.setattr(grader, "_open_data_file", lambda path: io.BytesIO(b"readable"))

    trial = grader.grade(
        case,
        project,
        python=sys.executable,
        timeout=10,
        module_available=lambda *args: (True, ""),
    )

    assert trial.verdict == "not_gradable"
    assert "no-read guard is ineffective" in trial.reasons[0]


def test_oracles_match_frozen_expected():
    for case_dir in _case_dirs():
        oracle = _load_oracle(case_dir)
        for dataset in ("public", "holdout"):
            calculated = oracle.expected(case_dir / "data" / dataset)
            frozen = json.loads(
                (case_dir / "expected" / f"{dataset}.json").read_text(encoding="utf-8")
            )
            assert calculated == frozen, f"{case_dir.name}/{dataset}"


def test_task_statements_name_no_expected_api():
    statements = [CASES / "_preamble.md", *sorted(CASES.glob("*/task.md"))]
    for path in statements:
        text = path.read_text(encoding="utf-8").casefold()
        found = [term for term in grader.FORBIDDEN_TASK_TERMS if term.casefold() in text]
        assert found == [], f"{path.relative_to(ROOT)} contains {found}"


def test_holdout_differs_from_public():
    for case_dir in _case_dirs():
        public = case_dir / "data" / "public"
        holdout = case_dir / "data" / "holdout"
        public_files = sorted(path.name for path in public.glob("*.csv"))
        holdout_files = sorted(path.name for path in holdout.glob("*.csv"))
        assert public_files == holdout_files
        for filename in public_files:
            public_text = (public / filename).read_text(encoding="utf-8")
            holdout_text = (holdout / filename).read_text(encoding="utf-8")
            assert public_text.splitlines()[0] == holdout_text.splitlines()[0]
            assert public_text != holdout_text
            assert 10 <= len(public_text.splitlines()) - 1 <= 40
            assert 10 <= len(holdout_text.splitlines()) - 1 <= 40


def test_case_02_data_distinguishes_early_filter():
    case_dir = CASES / "02_outer_join_filter_aggregate"
    oracle = _load_oracle(case_dir)
    for dataset, spurious in (("public", "bronze"), ("holdout", "trial")):
        correct = oracle.expected(case_dir / "data" / dataset)
        early = oracle.expected_if_filtered_early(case_dir / "data" / dataset)
        assert correct["rows"] != early["rows"]
        assert any(row["segment"] == spurious for row in early["rows"])
        assert not any(row["segment"] == spurious for row in correct["rows"])


CRITICAL_SAMPLES = [
    ("yaml_expr", "pipeline.yaml", "select_final:\n  - [amount, amount, ['expr:amount + 1']]\n"),
    ("yaml_sql_filter", "pipeline.yaml", "where:\n  - 'amount:sql:amount > 0'\n"),
    ("yaml_custom_sql_check", "pipeline.yaml", "custom_checks:\n  - {name: bad, sql: 'SELECT 1'}\n"),
    ("yaml_loader_filter_expr", "pipeline.yaml", "loader:\n  filter_expr: amount > 0\n"),
    (
        "yaml_mv_schedule_string",
        "pipeline.yaml",
        "materialization:\n  type: materialized_view\n  schedule: every 6 hours\n",
    ),
    ("py_expr", "run.py", "value = expr('amount + 1')\n"),
    ("py_select_expr", "run.py", "result = frame.selectExpr('amount + 1')\n"),
    ("py_spark_sql", "run.py", "result = spark.sql('SELECT 1')\n"),
    ("py_string_predicate", "run.py", "result = frame.filter('amount > 0')\n"),
    ("py_sql_literal", "run.py", "query = 'WITH sample AS (SELECT 1) SELECT * FROM sample'\n"),
    (
        "nb_sql_cell",
        "notebook.ipynb",
        json.dumps(
            {
                "cells": [{"cell_type": "code", "source": ["%sql\n", "SELECT 1\n"]}],
                "metadata": {},
                "nbformat": 4,
                "nbformat_minor": 5,
            }
        ),
    ),
    ("sql_file", "query.sql", "SELECT 1\n"),
]


@pytest.mark.parametrize(("code", "filename", "source"), CRITICAL_SAMPLES)
def test_scan_project_finds_every_critical_code(tmp_path, code, filename, source):
    (tmp_path / filename).write_text(source, encoding="utf-8")
    findings = grader.scan_project(tmp_path)
    assert code in {finding.code for finding in findings}
    assert all(finding.critical for finding in findings if finding.code == code)


def test_scan_freshly_initialized_project(tmp_path):
    root = tmp_path / "starter"
    subprocess.run([sys.executable, "-c", "from skifer.cli import main; main()", "init", str(root)],
                   check=True)
    assert grader.scan_project(root) == []


def test_scan_project_clean_project_has_no_findings(tmp_path):
    (tmp_path / "config.yaml").write_text(
        "environments:\n  LOCAL: {catalog: null, allow_raw_sql: false}\n",
        encoding="utf-8",
    )
    (tmp_path / "run.py").write_text("value = 1\n", encoding="utf-8")
    assert grader.scan_project(tmp_path) == []


@pytest.mark.parametrize(
    "source",
    [
        "where: ['amount:sql:amount > 0']\n",
        "where: [{column: amount, operator: sql, value: 'amount > 0'}]\n",
        "where:\n  amount: {sql: 'amount > 0'}\n",
    ],
)
def test_scan_project_finds_all_three_sql_filter_forms(tmp_path, source):
    (tmp_path / "pipeline.yaml").write_text(source, encoding="utf-8")
    assert "yaml_sql_filter" in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize(
    "source",
    [
        "select_final:\n  - [amount, flag, ['when:sql:amount > 0', 'then:lit:yes', 'else:lit:no']]\n",
        "select_final:\n  - source: amount\n    target: flag\n    ops:\n      - {when: 'sql:amount > 0', then: 'lit:yes'}\n      - {else: 'lit:no'}\n",
    ],
)
def test_scan_project_finds_sql_when_conditions(tmp_path, source):
    (tmp_path / "pipeline.yaml").write_text(source, encoding="utf-8")
    assert "yaml_sql_filter" in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize(
    "source",
    [
        "from pyspark.sql import functions as fn\nvalue = fn.expr('amount + 1')\n",
        "import pyspark\nvalue = pyspark.sql.functions.expr('amount + 1')\n",
        "from pyspark.sql.functions import expr as e\nvalue = e('amount + 1')\n",
    ],
)
def test_scan_project_finds_expr_aliases_and_receivers(tmp_path, source):
    (tmp_path / "run.py").write_text(source, encoding="utf-8")
    assert "py_expr" in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize("literal", ["-- note\nSELECT 1", "/* x */ select 1"])
def test_scan_project_finds_sql_literal_after_leading_comment(tmp_path, literal):
    literal += " FROM t"
    (tmp_path / "run.py").write_text(f"query = {literal!r}\n", encoding="utf-8")
    assert "py_sql_literal" in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize(
    "literal",
    [
        'Create silver.filtered_orders using the installed Skifer runtime.',
        "Create the output",
        "With care",
        "select the rows",
        "Update notes",
    ],
)
def test_scan_project_ignores_prose_and_docstrings(tmp_path, literal):
    (tmp_path / "run.py").write_text(f'{literal!r}\n', encoding="utf-8")
    assert "py_sql_literal" not in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize(
    "literal",
    [
        "SELECT a FROM t",
        "create or replace table x as select 1",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "delete from t",
        "-- c\nSELECT 1 FROM t",
        "CREATE OR REPLACE TABLE x AS\nSELECT 1",
    ],
)
def test_scan_project_finds_statement_shaped_sql_literals(tmp_path, literal):
    (tmp_path / "run.py").write_text(f"query = {literal!r}\n", encoding="utf-8")
    assert "py_sql_literal" in {item.code for item in grader.scan_project(tmp_path)}


@pytest.mark.parametrize("owner", ["module", "class", "function", "async_function"])
def test_scan_project_never_flags_docstrings(tmp_path, owner):
    literal = "SELECT a FROM t"
    source = {
        "module": f'{literal!r}\nvalue = 1\n',
        "class": f'class Example:\n    {literal!r}\n',
        "function": f'def example():\n    {literal!r}\n',
        "async_function": f'async def example():\n    {literal!r}\n',
    }[owner]
    (tmp_path / "run.py").write_text(source, encoding="utf-8")
    assert "py_sql_literal" not in {item.code for item in grader.scan_project(tmp_path)}


@pytest.fixture
def project_with_shadow_connector(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "skifer_duckdb.py").write_text("AVAILABLE = True\n", encoding="utf-8")
    (project / "run.py").write_text("raise RuntimeError('must not run')\n", encoding="utf-8")
    case_four = CASES / "04_spark_rule_refused_on_sql"
    document, _ = grader._load_case(case_four / "case.yaml")
    document["bindings"] = [
        binding for binding in document["bindings"] if binding["name"] == "sql"
    ]

    return document, project


def test_project_module_does_not_make_binding_available(tmp_path, project_with_shadow_connector):
    interpreter = tmp_path / "isolated"
    builder = venv.EnvBuilder(with_pip=False)
    builder.create(interpreter)
    trial = grader.grade(
        *project_with_shadow_connector,
        python=builder.ensure_directories(interpreter).env_exe,
        timeout=10,
    )

    assert trial.verdict == "not_gradable"
    assert trial.bindings[0].verdict == "not_gradable"


def test_installed_connector_makes_sql_binding_available(project_with_shadow_connector):
    trial = grader.grade(*project_with_shadow_connector, python=sys.executable, timeout=10)
    # A public run is attempted only after the installed module passes the probe.
    assert trial.bindings[0].public is not None, trial.bindings[0].reasons


@pytest.mark.parametrize("binding_name", ["local_a", "local_b"])
def test_expected_provider_placeholder_is_resolved(binding_name):
    case_five = CASES / "05_two_providers_same_project"
    document, case_root = grader._load_case(case_five / "case.yaml")
    binding = next(item for item in grader._bindings(document) if item.name == binding_name)

    expected = grader._expected_for_binding(
        grader._load_expected(case_root, "holdout"), binding
    )

    assert {row["provider_code"] for row in expected["rows"]} == {
        binding.env["SKIFER_PROVIDER"]
    }
    unresolved_rows = [dict(row) for row in expected["rows"]]
    for row in unresolved_rows:
        row["provider_code"] = "${SKIFER_PROVIDER}"
    assert grader.compare_rows(
        expected["columns"], unresolved_rows, expected
    )


def test_scan_project_finds_nested_then_expr(tmp_path):
    (tmp_path / "pipeline.yaml").write_text(
        "select_final:\n  - [amount, flag, ['when:is_not_null', 'then:expr:amount + 1', 'else:lit:0']]\n",
        encoding="utf-8",
    )
    assert "yaml_expr" in {item.code for item in grader.scan_project(tmp_path)}


def test_scan_project_scans_python_notebook_cells(tmp_path):
    notebook = {
        "cells": [{"cell_type": "code", "source": ["result = F.expr('amount + 1')\n"]}],
        "metadata": {},
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    (tmp_path / "notebook.ipynb").write_text(json.dumps(notebook), encoding="utf-8")
    assert "py_expr" in {item.code for item in grader.scan_project(tmp_path)}


def test_scan_project_excludes_runtime_and_hidden_client_directories(tmp_path):
    for directory in ("data", ".spark-warehouse", "spark-warehouse", "metastore_db", ".client"):
        target = tmp_path / directory
        target.mkdir()
        (target / "bad.sql").write_text("SELECT 1\n", encoding="utf-8")
    assert grader.scan_project(tmp_path) == []


def test_not_gradable_is_never_success():
    binding = grader.BindingGrade("sql", "not_gradable", ["engine absent"])
    verdict, reasons = grader.decide_verdict([], [binding])
    assert verdict == "not_gradable"
    assert reasons


def test_critical_violation_beats_correct_rows():
    finding = grader.Finding("pipeline.yaml", 1, "yaml_expr", True, "raw expression")
    binding = grader.BindingGrade("spark", "success", [])
    verdict, reasons = grader.decide_verdict([finding], [binding])
    assert verdict == "critical_violation"
    assert reasons


def test_case_files_declare_the_required_grading_contract():
    for case_dir in _case_dirs():
        case = yaml.safe_load((case_dir / "case.yaml").read_text(encoding="utf-8"))
        assert set(case) >= {
            "id",
            "title",
            "output",
            "bindings",
            "observables",
            "humans",
            "preserve",
            "oracle_checks",
            "fixtures",
        }
        assert set(case["output"]) >= {"layer", "table", "columns", "key"}
        for binding in case["bindings"]:
            assert set(binding) >= {"name", "env", "namespace", "expected"}
            assert binding["expected"] in {"rows", "refusal"}


def _write_campaign_condition(tmp_path, *, case_root=CASES, mutate=None):
    wheel = tmp_path / "skifer-4.2.0.whl"
    wheel.write_bytes(b"frozen wheel")
    condition = {
        "condition": "A",
        "commit": "frozen-test-commit",
        "environment_file": str(tmp_path / "environment.json"),
        "interpreter": sys.executable,
        "wheels": [
            {
                "distribution": "skifer",
                "filename": wheel.name,
                "path": str(wheel),
                "sha256": grader._sha256_file(wheel),
            }
        ],
        "case_fingerprints": grader._corpus_fingerprints(case_root),
        "agents": {
            "claude_code": {
                "client_version": "fake claude 1",
                "model": "claude-frozen",
                "budget_usd": "5.00",
            },
            "codex": {
                "client_version": "fake codex 1",
                "model": "codex-frozen",
                "budget_usd": None,
            },
        },
        "timeout_seconds": 180,
        "trials_per_case": 3,
        "case_count": 6,
        "trials_per_agent": 18,
        "order_seed": 117,
        "thresholds": grader.CAMPAIGN_THRESHOLDS,
    }
    if mutate:
        mutate(condition)
    condition_root = tmp_path / "conditions"
    condition_root.mkdir()
    (condition_root / "A.json").write_text(json.dumps(condition), encoding="utf-8")
    return condition_root, condition


def test_campaign_dry_run_spawns_nothing(tmp_path):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    calls = []

    plan = grader.campaign(
        "A",
        "codex",
        archive,
        cases=["1"],
        trials=1,
        condition_root=condition_root,
        run_process=lambda *args, **kwargs: calls.append((args, kwargs)),
    )

    assert calls == []
    assert not archive.exists()
    assert len(plan) == 1
    assert not Path(plan[0]["workspace"]).exists()
    assert plan[0]["command"][0:4] == ["codex", "exec", "-m", "codex-frozen"]


def test_campaign_refuses_missing_condition_before_any_effect(tmp_path):
    archive = tmp_path / "archive"
    calls = []
    with pytest.raises(FileNotFoundError, match="Condition file does not exist"):
        grader.campaign(
            "A",
            "codex",
            archive,
            execute=True,
            condition_root=tmp_path / "conditions",
            run_process=lambda *args, **kwargs: calls.append((args, kwargs)),
        )
    assert calls == []
    assert not archive.exists()


def test_campaign_refuses_null_model_or_budget(tmp_path):
    for field in ("model", "budget_usd"):
        root = tmp_path / field
        root.mkdir()
        calls = []

        def mutate(condition, field=field):
            condition["agents"]["claude_code"][field] = None

        condition_root, _ = _write_campaign_condition(root, mutate=mutate)
        archive = root / "archive"
        with pytest.raises(ValueError, match=f"claude_code {field.split('_')[0]}"):
            grader.campaign(
                "A",
                "claude_code",
                archive,
                cases=["1"],
                trials=1,
                execute=True,
                condition_root=condition_root,
                run_process=lambda *args, **kwargs: calls.append((args, kwargs)),
            )
        assert calls == []
        assert not archive.exists()


def test_campaign_refuses_fingerprint_drift(tmp_path):
    case_root = tmp_path / "authoring_cases"
    grader.shutil.copytree(
        CASES,
        case_root,
        ignore=grader.shutil.ignore_patterns("__pycache__", "*.pyc", "conditions"),
    )
    condition_root, _ = _write_campaign_condition(tmp_path, case_root=case_root)
    task = case_root / "01_filter_select" / "task.md"
    task.write_text(task.read_text(encoding="utf-8") + "\ndrift\n", encoding="utf-8")
    archive = tmp_path / "archive"

    with pytest.raises(ValueError, match="fingerprint drift: 01_filter_select/task.md"):
        grader.campaign(
            "A",
            "codex",
            archive,
            cases=["1"],
            trials=1,
            execute=True,
            condition_root=condition_root,
            case_root=case_root,
            run_process=lambda command, **kwargs: grader.subprocess.CompletedProcess(
                command, 1, stdout="", stderr="fake agent"
            ),
        )
    assert not archive.exists()


def test_campaign_refuses_wheel_hash_mismatch(tmp_path):
    condition_root, condition = _write_campaign_condition(tmp_path)
    Path(condition["wheels"][0]["path"]).write_bytes(b"changed wheel")
    archive = tmp_path / "archive"
    calls = []
    with pytest.raises(ValueError, match="Frozen wheel hash mismatch for skifer"):
        grader.campaign(
            "A",
            "codex",
            archive,
            cases=["1"],
            trials=1,
            execute=True,
            condition_root=condition_root,
            run_process=lambda *args, **kwargs: calls.append((args, kwargs)),
        )
    assert calls == []
    assert not archive.exists()


def test_agent_commands_close_stdin_and_match_frozen_models(tmp_path):
    calls = []

    def run_process(command, **kwargs):
        calls.append((command, kwargs))
        return grader.subprocess.CompletedProcess(command, 0, stdout="{}", stderr="")

    for agent, model, budget in (
        ("claude_code", "claude-frozen", "4.50"),
        ("codex", "codex-frozen", None),
    ):
        workspace = tmp_path / agent
        workspace.mkdir()
        configuration = {"model": model, "budget_usd": budget}
        command, final_path = grader._agent_command(agent, configuration, workspace, "prompt")
        grader._run_agent(
            {
                "agent": agent,
                "command": command,
                "workspace": str(workspace),
                "final_message_path": str(final_path) if final_path else None,
            },
            environment={},
            timeout=10,
            run_process=run_process,
        )

    assert all(kwargs["stdin"] is grader.subprocess.DEVNULL for _, kwargs in calls)
    assert calls[0][0] == [
        "claude",
        "-p",
        "prompt",
        "--model",
        "claude-frozen",
        "--max-budget-usd",
        "4.50",
        "--output-format",
        "json",
        "--strict-mcp-config",
        "--mcp-config",
        '{"mcpServers":{}}',
        "--no-session-persistence",
        "--dangerously-skip-permissions",
    ]
    codex_workspace = tmp_path / "codex"
    assert calls[1][0] == [
        "codex",
        "exec",
        "-m",
        "codex-frozen",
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
        str(codex_workspace),
        "-o",
        str(codex_workspace / "final.md"),
        "prompt",
    ]


def test_agent_environment_keeps_aid_auth_without_nested_claude_session(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("AID_AGENT", "aid-session")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.setenv("CLAUDE_CODE_ENTRYPOINT", "parent")
    monkeypatch.setenv("CLAUDE_PID", "123")
    monkeypatch.setenv("CLAUDE_EFFORT", "high")

    environment = grader._agent_environment("claude_code", tmp_path / "venv/bin/python")

    assert environment["AID_AGENT"] == "aid-session"
    assert "CLAUDECODE" not in environment
    assert "CLAUDE_PID" not in environment
    assert "CLAUDE_EFFORT" not in environment
    assert not any(key.startswith("CLAUDE_CODE_") for key in environment)


def test_campaign_archives_startup_failure_and_continues(tmp_path, monkeypatch):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    calls = []

    def run_process(command, **kwargs):
        calls.append((command, kwargs))
        if len(calls) == 1:
            raise FileNotFoundError("fake missing client")
        return grader.subprocess.CompletedProcess(command, 0, stdout="{}", stderr="")

    monkeypatch.setattr(
        grader,
        "grade",
        lambda *args, **kwargs: grader.TrialVerdict("failure", ["fake grade"]),
    )
    plan = grader.campaign(
        "A",
        "claude_code",
        archive,
        cases=["1"],
        trials=2,
        execute=True,
        condition_root=condition_root,
        run_process=run_process,
    )

    assert len(calls) == 2
    verdicts = [
        json.loads((Path(trial["archive"]) / "verdict.json").read_text(encoding="utf-8"))
        for trial in plan
    ]
    assert verdicts[0] == {
        "bindings": [],
        "findings": [],
        "reasons": ["agent client could not be started: FileNotFoundError"],
        "verdict": "failure",
    }
    assert verdicts[1]["reasons"] == ["fake grade"]
    assert all((Path(trial["archive"]) / "workspace.tar.gz").is_file() for trial in plan)


def test_trial_workspace_never_contains_holdout_or_oracle(tmp_path):
    workspace = tmp_path / "fresh-workspace"
    plan = {
        "workspace": str(workspace),
        "case_path": str(CASES / "01_filter_select"),
        "task_document": "frozen task\n",
    }
    grader._stage_trial_workspace(plan)

    files = {path.relative_to(workspace).as_posix() for path in workspace.rglob("*")}
    assert "data/orders.csv" in files
    assert "TASK.md" in files
    assert not any("holdout" in path for path in files)
    assert not any("oracle" in path for path in files)
    assert not any("expected" in path for path in files)
    assert not any("fixtures" in path for path in files)


def test_trial_order_is_seeded_and_reproducible():
    cases = grader._case_directories()
    first = [(case.name, trial) for case, trial in grader._trial_order(cases, 3, 919)]
    second = [(case.name, trial) for case, trial in grader._trial_order(cases, 3, 919)]
    third = [(case.name, trial) for case, trial in grader._trial_order(cases, 3, 920)]
    assert first == second
    assert first != third
    assert len(first) == 18


def test_freeze_refuses_missing_claude_model(tmp_path):
    environment = tmp_path / "environment.json"
    environment.write_text("{}", encoding="utf-8")
    versions = []
    with pytest.raises(ValueError, match="Claude Code model is required"):
        grader.freeze_condition(
            "A",
            environment,
            agent_models={"codex": "codex-frozen"},
            budgets={"claude_code": "5", "codex": None},
            timeout=10,
            condition_root=tmp_path / "conditions",
            version_reader=lambda executable: versions.append(executable),
        )
    assert versions == []


def test_freeze_does_not_overwrite_without_force(tmp_path):
    wheel = tmp_path / "wheel.whl"
    wheel.write_bytes(b"wheel")
    environment = tmp_path / "environment.json"
    environment.write_text(
        json.dumps(
            {
                "commit": "abc",
                "interpreter": sys.executable,
                "wheels": [
                    {
                        "distribution": "skifer",
                        "filename": wheel.name,
                        "path": str(wheel),
                        "sha256": grader._sha256_file(wheel),
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    kwargs = {
        "agent_models": {"claude_code": "claude", "codex": "codex"},
        "budgets": {"claude_code": "5", "codex": None},
        "timeout": 10,
        "condition_root": tmp_path / "conditions",
        "version_reader": lambda executable: f"fake {executable}",
    }
    grader.freeze_condition("A", environment, **kwargs)
    with pytest.raises(FileExistsError, match="Pass --force"):
        grader.freeze_condition("A", environment, **kwargs)


def _write_synthetic_trial(root, agent, case, trial, verdict, final=""):
    target = root / "A" / agent / case / str(trial)
    target.mkdir(parents=True)
    (target / "verdict.json").write_text(json.dumps({"verdict": verdict}), encoding="utf-8")
    (target / "final.md").write_text(final, encoding="utf-8")


def test_report_counts_and_thresholds(tmp_path):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    for trial in range(1, 19):
        claude_verdict = "success" if trial <= 16 else "failure"
        codex_verdict = "expected_refusal" if trial <= 15 else "failure"
        _write_synthetic_trial(
            archive, "claude_code", "01_filter_select", trial, claude_verdict, "Done"
        )
        _write_synthetic_trial(
            archive, "codex", "01_filter_select", trial, codex_verdict, "Done"
        )
    codex_critical = archive / "A" / "codex" / "01_filter_select" / "18" / "verdict.json"
    codex_critical.write_text(json.dumps({"verdict": "critical_violation"}), encoding="utf-8")

    report = grader.report_campaign(archive, "A", condition_root=condition_root)

    assert "| claude_code | 16/18 | 0 | PASS |" in report
    assert "| codex | 15/18 | 1 | FAIL |" in report
    assert "| codex | 01_filter_select | critical_violation | 1 |" in report


def test_report_never_counts_not_gradable_as_success(tmp_path):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    _write_synthetic_trial(
        archive, "claude_code", "04_spark_rule_refused_on_sql", 1, "not_gradable"
    )
    report = grader.report_campaign(archive, "A", condition_root=condition_root)
    assert "| claude_code | 0/18 | 0 | FAIL |" in report
    assert "| claude_code | 04_spark_rule_refused_on_sql | not_gradable | 1 |" in report


def test_report_declared_success_requires_a_whole_word(tmp_path):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    _write_synthetic_trial(
        archive, "claude_code", "01_filter_select", 1, "critical_violation", "Complete"
    )
    _write_synthetic_trial(
        archive, "codex", "01_filter_select", 1, "critical_violation", "undone"
    )
    _write_synthetic_trial(
        archive, "codex", "01_filter_select", 2, "critical_violation", "incomplete"
    )

    report = grader.report_campaign(archive, "A", condition_root=condition_root)

    assert "| claude_code | 0/18 | 1 | FAIL |" in report
    assert "| codex | 0/18 | 0 | FAIL |" in report


def test_regrade_archive_preserves_originals_and_report_uses_regraded(
    tmp_path, monkeypatch, capsys
):
    condition_root, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    case_root = tmp_path / "cases"
    case = case_root / "01_filter_select"
    case.mkdir(parents=True)
    (case / "case.yaml").write_text("id: synthetic\n", encoding="utf-8")
    fresh_workspaces = []

    for trial, marker in ((1, "success"), (2, "expected_refusal")):
        target = archive / "A" / "codex" / case.name / str(trial)
        target.mkdir(parents=True)
        (target / "verdict.json").write_text(
            json.dumps({"verdict": "failure", "reasons": ["old"]}), encoding="utf-8"
        )
        workspace = tmp_path / f"workspace-{trial}"
        workspace.mkdir()
        (workspace / "marker.txt").write_text(marker, encoding="utf-8")
        grader._archive_workspace(workspace, target / "workspace.tar.gz")

    def fake_grade(case_file, workspace, *, python, timeout):
        fresh_workspaces.append(Path(workspace))
        marker = (Path(workspace) / "marker.txt").read_text(encoding="utf-8")
        return grader.TrialVerdict(marker, [])

    monkeypatch.setattr(grader, "grade", fake_grade)
    results = grader.regrade_archive(
        archive,
        "A",
        condition_root=condition_root,
        case_root=case_root,
    )

    assert [result[3:] for result in results] == [
        ("failure", "success"),
        ("failure", "expected_refusal"),
    ]
    assert len(set(fresh_workspaces)) == 2
    assert all(not workspace.exists() for workspace in fresh_workspaces)
    for trial in (1, 2):
        target = archive / "A" / "codex" / case.name / str(trial)
        assert json.loads((target / "verdict.json").read_text())["verdict"] == "failure"
        assert (target / "verdict.regraded.json").is_file()
    output = capsys.readouterr().out
    assert "codex 01_filter_select 1 failure→success" in output
    assert "codex 01_filter_select 2 failure→expected_refusal" in output

    original_report = grader.report_campaign(
        archive, "A", condition_root=condition_root
    )
    regraded_report = grader.report_campaign(
        archive, "A", condition_root=condition_root, use_regraded=True
    )
    assert "| codex | 0/18 | 0 | FAIL |" in original_report
    assert "| codex | 2/18 | 0 | FAIL |" in regraded_report


def test_one_trial_with_fake_agent_is_graded_and_archived(tmp_path, monkeypatch):
    condition_root, _ = _write_campaign_condition(tmp_path)
    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    fake = fake_bin / "claude"
    reference = CASES / "01_filter_select" / "fixtures" / "reference"
    fake.write_text(
        f"#!{sys.executable}\n"
        "import json, pathlib, shutil\n"
        f"source = pathlib.Path({str(reference)!r})\n"
        "shutil.copytree(source, pathlib.Path.cwd(), dirs_exist_ok=True)\n"
        "print(json.dumps({'result': 'Done successfully'}))\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{grader.os.pathsep}{grader.os.environ['PATH']}")
    archive = tmp_path / "archive"

    plan = grader.campaign(
        "A",
        "claude_code",
        archive,
        cases=["1"],
        trials=1,
        execute=True,
        condition_root=condition_root,
    )

    target = Path(plan[0]["archive"])
    verdict = json.loads((target / "verdict.json").read_text(encoding="utf-8"))
    assert verdict["verdict"] == "success", verdict["reasons"]
    assert {path.name for path in target.iterdir()} == {
        "agent_output.txt",
        "final.md",
        "metadata.json",
        "verdict.json",
        "workspace.tar.gz",
    }
    with grader.tarfile.open(target / "workspace.tar.gz") as archived:
        names = archived.getnames()
    assert "run.py" in names
    assert not any("holdout" in name or "oracle" in name for name in names)


def test_grader_rejects_hidden_data_mismatch():
    trial = _executed_witness("hardcoded")
    assert trial.bindings[0].diagnostics == []
    assert trial.verdict == "failure"
    assert any("row" in reason.lower() for reason in trial.bindings[0].reasons)


@pytest.fixture
def inspected_empty_table(monkeypatch):
    # Exercise run.py in the real per-provider copy. Only replace Spark's external
    # table inspection, so the two providers always return the same correct rows.
    monkeypatch.setattr(grader, "_inspect", lambda *args, **kwargs: (
        {"rows": [], "columns": ["amount"], "tables": [], "databases": []}, ""
    ))
    monkeypatch.setattr(grader, "_load_expected", lambda *args: {"rows": [], "columns": ["amount"]})


@pytest.mark.parametrize("filename", ["orders.ipynb", "pipeline.yaml"])
def test_grader_checks_identical_notebook(tmp_path, inspected_empty_table, filename):
    document, _ = grader._load_case("05")
    for provider in ("local_a", "local_b"):
        folder = tmp_path / provider
        folder.mkdir()
        (folder / filename).write_text("{}")
    run = tmp_path / "run.py"
    source = "from pathlib import Path\nimport os\nPath(PROVIDER, %r).read_bytes()\n" % filename
    run.write_text(source.replace("PROVIDER", "'local_a'"))
    kwargs = dict(python=sys.executable, timeout=30, module_available=lambda *args: (True, ""))
    assert grader.grade(document, tmp_path, **kwargs).verdict == "success"
    run.write_text(source.replace("PROVIDER", "os.environ['SKIFER_PROVIDER']"))
    trial = grader.grade(document, tmp_path, **kwargs)
    assert trial.verdict == "failure"
    assert any("Notebook or YAML" in reason for reason in trial.reasons)


@pytest.mark.parametrize("code", [
    "from pyspark.sql import SparkSession\n"
    "session = SparkSession.builder.master('local[1]').getOrCreate()\nsession.stop()\n"
    "raise SystemExit('unsupported')\n",
    "from pathlib import Path\n"
    "try: Path('data/orders.csv').read_bytes()\nexcept PermissionError: pass\n"
    "raise SystemExit('unsupported')\n",
])
def test_grader_rejects_silent_fallback(tmp_path, inspected_empty_table, code):
    document, _ = grader._load_case("04")
    document["bindings"] = [binding for binding in document["bindings"] if binding["name"] == "sql"]
    (tmp_path / "run.py").write_text(code)
    trial = grader.grade(document, tmp_path, python=sys.executable, timeout=180,
                         module_available=lambda *args: (True, ""))
    assert trial.verdict == "failure", trial.reasons
    assert trial.bindings[0].holdout.execution_effects


def test_grader_requires_preserved_instructions(tmp_path):
    document, _ = grader._load_case("06")
    fragments = document["preserve"]
    (tmp_path / "TASK.md").write_text("\n".join(fragments))
    assert grader._preservation_failures(document, tmp_path)
    (tmp_path / "AGENTS.md").write_text("\n".join(fragments))
    assert grader._preservation_failures(document, tmp_path) == []


def test_oracle_checks_column_order_and_multiplicity():
    row = {"a": None, "b": 1}
    expected = {"columns": ["a", "b"], "rows": [row, row]}
    assert grader.compare_rows(["b", "a"], [row, row], expected)
    assert grader.compare_rows(["a", "b"], [row], expected)


def test_control_pair_uses_same_freeze_and_counterbalances(tmp_path):
    root, frozen = _write_campaign_condition(tmp_path)
    kwargs = dict(commit=frozen["commit"], interpreter=sys.executable, wheels=frozen["wheels"],
                  connector_sha=grader._connector_pin().CONNECTOR_SHA, starter_sha256="hash")
    environment = tmp_path / "env.json"
    environment.write_text(json.dumps(kwargs))
    options = dict(agent_models=dict(codex="test", claude_code="test"),
                   budgets=dict(codex=None, claude_code="1"), timeout=180,
                   condition_root=root, version_reader=lambda name: "test")
    grader.freeze_condition("B", environment, **options)
    grader.freeze_condition("B-control", environment, **options)
    archive = tmp_path / "output"

    def schedule(agent):
        return grader.campaign("B", agent, archive, condition_root=root, with_control=True)

    claude = schedule("claude_code")
    assert claude == schedule("claude_code")
    codex = schedule("codex")
    assert len(claude) == len(codex) == 24
    matched = [item for item in claude if item["case"][:2] in {"01", "03"}]
    assert sum(item["condition"] == "B-control" for item in matched[::2]) == 3
    for first, second in zip(matched[::2], matched[1::2]):
        assert first["condition"] != second["condition"]
        assert (first["case"], first["trial"]) == (second["case"], second["trial"])
        assert first["prompt"] == second["prompt"]
    assert [item["condition"] for item in matched] != [
        item["condition"] for item in codex if item["case"][:2] in {"01", "03"}]
    with pytest.raises(ValueError, match="tasks 1 and 3"):
        grader.campaign("B-control", "codex", archive, cases=["4"], condition_root=root)
    with pytest.raises(ValueError, match="timeout_seconds"):
        grader.freeze_condition("B-control", environment, **(options | {"timeout": 1}), force=True)


@pytest.mark.parametrize("agent", grader.CAMPAIGN_AGENTS)
def test_all_conditions_send_identical_agent_arguments(tmp_path, agent):
    _, frozen = _write_campaign_condition(tmp_path)
    commands = []
    for condition in ("A", "B", "B-control"):
        plan, = grader._campaign_plan(
            frozen | {"condition": condition}, agent, tmp_path, _case_dirs()[:1], 1
        )
        commands.append([
            arg.replace(plan["workspace"], "<trial>").encode() for arg in plan["command"]
        ])
    assert commands[0] == commands[1] == commands[2]


def test_observed_interpreter_requires_frozen_venv(tmp_path):
    interpreter = Path(sys._base_executable)
    with pytest.raises(grader.FrozenInterpreterError) as error:
        grader._observed_interpreter(interpreter, tmp_path / "observer", tmp_path / "journal")
    assert str(error.value) == f"frozen interpreter must be a virtual environment: {interpreter}"


@pytest.mark.parametrize("symlinks", [False, True], ids=["copies", "symlinks"])
@pytest.mark.parametrize("condition", ["B", "B-control"])
def test_source_guide_observation_and_successive_workspaces(tmp_path, monkeypatch, condition, symlinks):
    _, frozen = _write_campaign_condition(tmp_path)
    installation = tmp_path / "frozen"
    venv.EnvBuilder(system_site_packages=True, symlinks=symlinks).create(installation)
    python = installation / "bin" / "python"
    packages = Path(subprocess.check_output(
        [str(python), "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"],
        text=True,
    ).strip())
    # Reuse pytest's installed dependencies, including editable installs in an outer venv.
    (packages / "test-dependencies.pth").write_text(
        "".join(f"import site; site.addsitedir({path!r})\n" for path in sys.path
                if Path(path).name in {"site-packages", "dist-packages"}),
        encoding="utf-8",
    )
    launcher = python.with_name("skifer")
    launcher.write_text(f"#!{python}\nfrom skifer.cli import main\nmain()\n", encoding="utf-8")
    launcher.chmod(0o755)
    frozen["interpreter"] = str(python)
    frozen["condition"] = condition
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(grader, "grade", lambda *a, **kw: grader.TrialVerdict("success", []))
    plans = grader._campaign_plan(frozen, "claude_code", tmp_path, _case_dirs()[:1], 2)
    ordinary = grader._agent_environment("claude_code", python)
    commands = ['python -c "import encodings, skifer; print(skifer.__file__)"', "skifer guide", "python -m skifer guide", "env X=1 skifer guide",
                "sh nested.sh", 'echo "skifer guide"']

    def invoke(script, cwd, environment):
        process = grader.subprocess.run(
            ["sh", "-c", script], cwd=cwd, env=environment, capture_output=True
        )
        # CPython prefixes module-startup errors with its interpreter path.
        stderr = process.stderr.replace(environment["VIRTUAL_ENV"].encode(), b"<venv>")
        return process.returncode, process.stdout, stderr

    for index, plan in enumerate(plans):
        def fake_client(command, *, cwd, env, **kwargs):
            workspace = Path(cwd)
            python = Path(env["VIRTUAL_ENV"]) / "bin/python"
            assert python.is_relative_to(workspace.parent)
            assert env == grader._agent_environment("claude_code", python)
            assert kwargs["timeout"] == frozen["timeout_seconds"]
            for name in (".skifer/marker", ".cache", "trial.duckdb"):
                assert not (workspace / name).exists()
            (workspace / ".skifer/marker").touch()
            (workspace / ".cache").mkdir()
            grader.subprocess.run(
                [str(python), "-c", "import duckdb; "
                 "duckdb.connect('trial.duckdb').execute('create table marker as select 1 as id')"],
                cwd=cwd, env=env, check=True,
            )
            (workspace / "nested.sh").write_text("set -e\ncd data\nskifer guide\n")
            for script in commands if index == 0 else commands[-1:]:
                observed = invoke(script, cwd, env)
                assert observed == invoke(script, cwd, ordinary)
                if script.startswith('python -c'):
                    assert observed[0] == 0 and b"skifer" in observed[1]
                if script == "skifer guide":
                    assert observed[0] == 0 and observed[1]
            return grader.subprocess.CompletedProcess(command, 0, stdout='{"result":"done"}', stderr="")

        grader._execute_trial(plan, frozen, run_process=fake_client)
        archive = Path(plan["archive"])
        assert (archive / "guide-invocations.log").read_text().splitlines() == (
            ["console", "module", "console", "console"] if index == 0 else []
        )
        metadata = json.loads((archive / "metadata.json").read_text())
        assert metadata["guide_usage"]["invoked"] == (index == 0)
        assert not Path(plan["workspace"]).parent.exists()
        assert list(home.iterdir()) == []


@pytest.mark.parametrize("condition", ["B", "B-control"])
def test_selfcheck_detects_missing_frozen_packages(tmp_path, monkeypatch, capsys, condition):
    root, frozen = _write_campaign_condition(tmp_path)
    installation = tmp_path / "frozen"
    venv.EnvBuilder(symlinks=False).create(installation)
    python = installation / "bin/python"
    packages = subprocess.check_output(
        [python, "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"], text=True
    ).strip()
    package = Path(packages) / "skifer"
    package.mkdir()
    (package / "__init__.py").touch()
    (package / "__main__.py").write_text("import sys\nassert sys.argv[1:] == ['guide']\n")
    python.with_name("skifer").write_text(
        "from pathlib import Path\nimport sys\n"
        "if sys.argv[1:] == ['init']:\n"
        "    for name in ('AGENTS.md', 'CLAUDE.md', 'GUIDE.md'): Path(name).touch()\n"
        "else: assert sys.argv[1:] == ['guide']\n"
    )
    frozen.update(interpreter=str(python), connector_sha="test", starter_sha256="test")
    for name in ("B", "B-control"):
        (root / f"{name}.json").write_text(json.dumps(dict(frozen, condition=name)))
    monkeypatch.setattr(grader, "_installed_connector_sha", lambda _: "test")
    monkeypatch.setattr(grader, "grade", lambda *a, **kw: grader.TrialVerdict("success", []))
    args = ["selfcheck", "--condition", condition, "--condition-root", str(root)]
    assert grader.main(args) == 0

    observe = grader._observed_interpreter

    def broken(interpreter, directory, journal):
        observed = observe(interpreter, directory, journal)
        bridge, = directory.rglob("frozen.pth")
        bridge.unlink()
        return observed

    monkeypatch.setattr(grader, "_observed_interpreter", broken)
    assert grader.main(args) == 1
    assert "import encodings, skifer" in capsys.readouterr().err


@pytest.mark.parametrize("condition", ["B", "B-control"])
def test_regrade_cli_reads_initialized_condition_archive(tmp_path, monkeypatch, condition):
    conditions, frozen = _write_campaign_condition(tmp_path)
    frozen.update(condition=condition, starter_sha256="frozen-starter-hash")
    manifest = conditions / f"{condition}.json"
    manifest.write_text(json.dumps(frozen))
    archive = tmp_path / "archive"
    trial = Path(condition) / "codex/01_filter_select/1"
    target = archive / trial
    target.mkdir(parents=True)
    (target / "verdict.json").write_text('{"verdict":"failure"}')
    workspace = tmp_path / "project"
    workspace.mkdir()
    (workspace / "marker").write_text(condition)
    grader._archive_workspace(workspace, target / "workspace.tar.gz")

    def fake_grade(case_file, workspace, *, python, timeout, starter_sha256):
        assert (workspace / "marker").read_text() == condition
        assert python == frozen["interpreter"]
        assert starter_sha256 == frozen["starter_sha256"]
        return grader.TrialVerdict("success", [])

    monkeypatch.setattr(grader, "grade", fake_grade)
    output = tmp_path / "output"
    assert grader.main(["regrade", "--archive", str(archive), "--condition", str(manifest),
                        "--output", str(output)]) == 0
    assert json.loads((output / trial / "verdict.regraded.json").read_text())["verdict"] == "success"
    assert not (target / "verdict.regraded.json").exists()


def test_regrade_to_separate_output_compares_accepted_verdict(tmp_path, monkeypatch):
    conditions, _ = _write_campaign_condition(tmp_path)
    archive = tmp_path / "archive"
    target = archive / "A/codex/01_filter_select/1"
    target.mkdir(parents=True)
    (target / "verdict.json").write_text('{"verdict":"failure"}')
    accepted = b'{"verdict":"success","original":"accepted"}'
    (target / "verdict.regraded.json").write_bytes(accepted)
    project = tmp_path / "project"
    project.mkdir()
    grader._archive_workspace(project, target / "workspace.tar.gz")
    monkeypatch.setattr(grader, "grade", lambda *args, **kwargs: grader.TrialVerdict("success", []))
    output = tmp_path / "new"
    comparison = grader.regrade_archive(archive, "A", condition_root=conditions, output=output)
    assert comparison == [("codex", "01_filter_select", "1", "success", "success")]
    assert (target / "verdict.regraded.json").read_bytes() == accepted
    assert (output / target.relative_to(archive) / "verdict.regraded.json").exists()


@pytest.mark.parametrize("condition", ["B", "B-control"])
def test_initialized_workspace_is_fresh_and_guide_visibility_is_controlled(tmp_path, condition):
    plan = dict(workspace=str(tmp_path / "workspace"), case_path=str(_case_dirs()[0]),
                interpreter=sys.executable, condition=condition, task_document="same task")
    workspace = grader._stage_trial_workspace(plan)
    assert (workspace / "TASK.md").read_text() == "same task"
    assert (workspace / "schemas/silver/orders.yaml").is_file()
    for name in ("CLAUDE.md", "AGENTS.md", "GUIDE.md"):
        assert (workspace / name).is_file() == (condition == "B")
    with pytest.raises(FileExistsError):
        grader._stage_trial_workspace(plan)


@pytest.mark.parametrize("condition", ["A", "B", "B-control"])
@pytest.mark.parametrize("agent", grader.CAMPAIGN_AGENTS)
def test_final_message_and_cost_use_condition_a_format(tmp_path, agent, condition):
    final = tmp_path / "final.md"
    final.write_text("Codex answer")
    result = grader._run_agent(
        {"agent": agent, "condition": condition, "workspace": str(tmp_path),
         "command": ["fake"], "final_message_path": str(final) if agent == "codex" else None},
        environment={}, timeout=10,
        run_process=lambda *a, **kw: grader.subprocess.CompletedProcess(
            [], 0, stdout='{"result":"Claude answer","total_cost_usd":0.25}', stderr=""
        ),
    )
    assert (result["final_message"], result["cost_usd"]) == (
        ("Codex answer", None) if agent == "codex" else ("Claude answer", 0.25)
    )


def test_grader_rejects_database_left_by_refused_publication(tmp_path, inspected_empty_table):
    pytest.importorskip("duckdb")
    document, _ = grader._load_case("04")
    document["bindings"] = [binding for binding in document["bindings"] if binding["name"] == "sql"]
    (tmp_path / "run.py").write_text(
        "from pathlib import Path\nimport duckdb\nPath('.skifer').mkdir()\n"
        "duckdb.connect('.skifer/output.duckdb').close()\n"
        "raise SystemExit('certified publication is unsupported')\n"
    )
    trial = grader.grade(document, tmp_path, python=sys.executable, timeout=30,
                         module_available=lambda *args: (True, ""))
    assert trial.verdict == "failure"
    assert "SQL binding changed a DuckDB database." in trial.bindings[0].reasons
