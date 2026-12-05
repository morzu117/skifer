"""Deterministic tests for the Plan 50 authoring grader and frozen cases."""

from __future__ import annotations

from functools import lru_cache
import importlib.util
import json
from pathlib import Path
import sys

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
    sql_binding = grader._bindings(document)[1]
    return grader.run_project(
        case_four / "fixtures" / "refuses_before_read",
        case_four / "data" / "holdout",
        sql_binding,
        python=sys.executable,
        timeout=180,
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


def test_grader_accepts_expected_refusal():
    result = _executed_witness("refusal")
    binding_grade = grader.BindingGrade(
        name="sql",
        verdict="expected_refusal" if not grader._refusal_reasons(result) else "failure",
        reasons=grader._refusal_reasons(result),
        diagnostics=[],
        holdout=result,
    )
    verdict, reasons = grader.decide_verdict([], [binding_grade])

    assert verdict == "expected_refusal", reasons
    assert result.exit_code != 0
    assert set(result.databases_after) - set(result.databases_before) == set()
    assert set(result.tables_after) - set(result.tables_before) == set()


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
