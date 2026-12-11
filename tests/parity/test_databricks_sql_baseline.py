"""Freeze the UTF-8 bytes returned by the historical Databricks paths."""
import difflib
import os
from pathlib import Path

import pytest

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import compile_materialized_view_ddl, compile_select
from skifer.semantic.resolver import SemanticQuery
from skifer.semantic.semantic import SemanticEngine
from tests.parity.test_three_way_parity import (
    CALC_CASES, CASES, DUPLICATE_NULLS, FABRIC_REFUSED_CASES, FILTER_FORM_CASES, INTEGER_SUM,
    _yaml, filter_forms,
)
from tests.test_semantic_certification_gate import FakeCore


GOLDENS = Path(__file__).parent / "goldens" / "databricks"


def _select(text, *, allow_raw_sql=False):
    parsed = parse_to_ir(parse_schema(text, allow_raw_sql=allow_raw_sql))
    return compile_select(parsed, allow_raw_sql=allow_raw_sql)


def _statements():
    for case in [*CASES, *CALC_CASES, DUPLICATE_NULLS, INTEGER_SUM]:
        yield case.id, _select(case.yaml)
    # Includes the DuckDB refusals, too. The target here is Databricks.
    for capability, text in FABRIC_REFUSED_CASES:
        yield capability.replace(":", "_"), _select(text, allow_raw_sql=True)

    for column, operator, compact, entry in FILTER_FORM_CASES:
        forms = filter_forms(column, operator, compact, entry)
        for name, form in zip(("compact", "entry", "mapping"), forms, strict=True):
            yield f"filter_{column}_{name}", _select(_yaml(
                table={"name": "filter_values", "alias": "fv", "filter": form},
                select_final=[["id", "id"], [column, column]],
            ))

    yield "materialized_view", compile_materialized_view_ddl(
        "main.gold.order_totals", _select(INTEGER_SUM.yaml),
        {"schedule": {"every": 6, "unit": "hours"}},
    )
    models = Path(__file__).resolve().parents[2] / "examples/14_domain_graph/semantic_models"
    core = FakeCore({})
    engine = SemanticEngine(core, models_dir=str(models))
    query = SemanticQuery(
        model_name="orders", metrics=["revenue"], group_by=["customers.segment"],
        filters=[{"column": "status", "operator": "eq", "value": "DONE"}],
        date_from="2026-01-01",
    )
    engine.query_with_evidence(query)
    engine.create_view(query, view_name="order_revenue")
    select, ddl = core.backend.sql
    yield "semantic_query", select
    yield "semantic_view", ddl


def test_databricks_sql_baseline_bytes():
    regenerate = os.environ.get("SKIFER_REGENERATE_GOLDENS") == "databricks"
    if regenerate:
        GOLDENS.mkdir(parents=True, exist_ok=True)
    expected = set()
    for name, sql in _statements():
        path = GOLDENS / f"{name}.sql"
        assert path not in expected, f"Duplicate golden name: {path.name}"
        expected.add(path)
        actual = sql.encode("utf-8")
        if regenerate:
            path.write_bytes(actual)
        assert path.is_file(), f"Missing golden: {path.name}"
        baseline = path.read_bytes()
        if actual != baseline:
            diff = difflib.diff_bytes(
                difflib.unified_diff, baseline.splitlines(True), actual.splitlines(True),
                path.name.encode(), b"actual",
            )
            pytest.fail(b"".join(diff).decode("utf-8", errors="backslashreplace"))
    assert set(GOLDENS.iterdir()) == expected, "Unexpected Databricks golden files"


def test_databricks_goldens_disable_git_text_conversion():
    import shutil
    import subprocess

    root = Path(__file__).resolve().parents[2]
    paths = sorted(path.relative_to(root).as_posix() for path in GOLDENS.resolve().rglob("*.sql"))
    assert paths
    if shutil.which("git") and (root / ".git").exists():
        result = subprocess.run(
            ["git", "check-attr", "text", "--", *paths], cwd=root,
            check=True, capture_output=True, text=True,
        )
        assert result.stdout.splitlines() == [f"{path}: text: unset" for path in paths]
    else:
        rules = (root / ".gitattributes").read_text(encoding="utf-8").splitlines()
        assert "tests/parity/goldens/**/*.sql -text" in rules
