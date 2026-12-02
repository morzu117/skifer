"""Freeze the Plan 48.0 Fabric probe.

Golden files contain only the exact rendered SQL, encoded as UTF-8, with no
trailing newline.  Generation writes the rendered string unchanged and tests
read it unchanged with :meth:`Path.read_text`.
"""

import re
from pathlib import Path

import pytest

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import SqlCompilationError, compile_select
from tests.parity.test_three_way_parity import CASES


GOLDEN_DIR = Path(__file__).parent / "goldens" / "fabric"
REFUSED_CASES = {
    "split_literal": re.compile(r"split", re.IGNORECASE),
    "date_formats": re.compile(r"to_date|str_to_time", re.IGNORECASE),
    "functional_dependency_first_last": re.compile(r"first|last|using", re.IGNORECASE),
}
RENDERED_CASE_IDS = {
    "comparison_filters",
    "membership_ranges_groups",
    "text_filters",
    "nulls_where_groups",
    "text_ops_fields",
    "numeric_ops",
    "bounded_casts",
    "conditional_compact",
    "conditional_mapping_add_columns",
    "aggregates_having",
    "double_statistics",
    "double_dispersion",
    "approx_distinct_small_cardinality",
    "decimal_text_on_non_integer_columns",
    "join_inner",
    "join_left",
    "join_right",
    "join_full",
    "join_cross",
    "join_left_semi",
    "join_left_anti",
}
RENDERED_CASES = [case for case in CASES if case.id in RENDERED_CASE_IDS]
FORBIDDEN_FABRIC_SQL = re.compile(
    r"\b(?:REGEXP_SPLIT|STR_TO_TIME|FIRST|LAST|APPROX_DISTINCT|VARIANCE)\s*\("
    r"|\sUSING\s|\bUSING\s*\(",
    re.IGNORECASE,
)
FABRIC_RENDER_XFAIL = pytest.mark.xfail(
    strict=True,
    reason="Plan 48.1 adds the fabric target and its render guard",
)


@FABRIC_RENDER_XFAIL
@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_fabric_render_probe(case):
    parsed = parse_to_ir(parse_schema(case.yaml))
    refusal_pattern = REFUSED_CASES.get(case.id)
    if refusal_pattern is not None:
        with pytest.raises(SqlCompilationError) as error:
            compile_select(parsed, dialect="fabric")
        message = str(error.value)
        assert "Unknown SQL dialect" not in message
        assert refusal_pattern.search(message)
        return

    rendered = compile_select(parsed, dialect="fabric")
    golden = (GOLDEN_DIR / f"{case.id}.sql").read_text(encoding="utf-8")
    assert not golden.endswith("\n")
    assert rendered == golden


@FABRIC_RENDER_XFAIL
@pytest.mark.parametrize("case", RENDERED_CASES, ids=lambda case: case.id)
def test_rendered_fabric_sql_has_no_known_faulty_construct(case):
    rendered = compile_select(
        parse_to_ir(parse_schema(case.yaml)),
        dialect="fabric",
    )
    assert FORBIDDEN_FABRIC_SQL.search(rendered) is None


def test_fabric_probe_classification_and_goldens_are_exhaustive():
    case_ids = {case.id for case in CASES}
    assert set(REFUSED_CASES) | RENDERED_CASE_IDS == case_ids
    assert set(REFUSED_CASES).isdisjoint(RENDERED_CASE_IDS)
    assert {path.name for path in GOLDEN_DIR.iterdir()} == {
        f"{case_id}.sql" for case_id in RENDERED_CASE_IDS
    }
