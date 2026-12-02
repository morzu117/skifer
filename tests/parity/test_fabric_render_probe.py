"""Freeze the Plan 48.0 Fabric probe.

Golden files contain only the exact rendered SQL, encoded as UTF-8, with no
trailing newline.  Generation writes the rendered string unchanged and tests
read it unchanged with :meth:`Path.read_text`.
"""

import re
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.capability_matrix import Refused
from skifer.core.sql_compiler import SqlCompilationError, compile_select
from skifer.core.sql_compiler import capability_report
from tests.parity.test_three_way_parity import CASES


GOLDEN_DIR = Path(__file__).parent / "goldens" / "fabric"
REFUSED_CASES = {
    "split_literal": re.compile(r"split", re.IGNORECASE),
    "date_formats": re.compile(r"to_date|str_to_time", re.IGNORECASE),
    "functional_dependency_first_last": re.compile(r"first|last|using", re.IGNORECASE),
}
REFUSED_CASES.update(
    {
        "split_literal": re.compile(
            r"(?:\bREGEXP_SPLIT\b|\bSPLIT\b|['\"]?op:split['\"]?)"
        ),
        "date_formats": re.compile(
            r"(?:\bTO_DATE\b|\bSTR_TO_TIME\b|['\"]?op:to_date['\"]?)"
        ),
        "functional_dependency_first_last": re.compile(
            r"(?:\bFIRST\b|\bLAST\b|\bUSING\b|['\"]?agg:(?:first|last)['\"]?)"
        ),
        "aggregates_having": re.compile(r"\bHAVING\b"),
    }
)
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
def _having_select_aliases(statement: exp.Expression) -> set[str]:
    references = set()
    for select in statement.find_all(exp.Select):
        having = select.args.get("having")
        if having is None:
            continue
        aliases = {
            projection.alias.casefold()
            for projection in select.expressions
            if isinstance(projection, exp.Alias)
        }
        references.update(
            column.name.casefold()
            for column in having.find_all(exp.Column)
            if column.find_ancestor(exp.Select) is select
            and column.name.casefold() in aliases
        )
    return references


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


@pytest.mark.parametrize("case", RENDERED_CASES, ids=lambda case: case.id)
def test_rendered_fabric_sql_has_no_known_faulty_construct(case):
    rendered = compile_select(
        parse_to_ir(parse_schema(case.yaml)),
        dialect="fabric",
    )
    statement = sqlglot.parse_one(rendered, read="fabric")
    assert _having_select_aliases(statement) == set()
    assert FORBIDDEN_FABRIC_SQL.search(rendered) is None


@pytest.mark.parametrize("case_id", sorted(RENDERED_CASE_IDS))
def test_expected_fabric_golden_is_well_formed(case_id):
    path = GOLDEN_DIR / f"{case_id}.sql"
    assert path.is_file()
    sql = path.read_bytes().decode("utf-8")
    assert sql.strip()
    assert not sql.endswith(("\r", "\n"))
    statements = sqlglot.parse(sql, read="fabric")
    assert len(statements) == 1
    assert statements[0] is not None
    statement = sqlglot.parse_one(sql, read="fabric")
    assert _having_select_aliases(statement) == set()


@pytest.mark.parametrize(
    ("sql", "is_forbidden"),
    [
        ("REGEXP_SPLIT([sku], '-')[0]", True),
        ("CAST(STR_TO_TIME([d], '%Y-%mstrict-%dstrict') AS DATE)", True),
        ("FIRST([c])", True),
        ("LAST([c])", True),
        ("INNER JOIN [cty] USING ([country])", True),
        ("APPROX_DISTINCT([c])", True),
        ("VARIANCE([x])", True),
        ("VAR([x])", False),
        ("APPROX_COUNT_DISTINCT([c])", False),
        ("STDEV([x])", False),
        ("COUNT_BIG(*)", False),
        ("[last_name]", False),
        ("[first_name]", False),
    ],
)
def test_forbidden_fabric_sql_pattern(sql, is_forbidden):
    assert bool(FORBIDDEN_FABRIC_SQL.search(sql)) is is_forbidden


@pytest.mark.parametrize(
    ("case_id", "message", "matches"),
    [
        ("split_literal", "SPLIT", True),
        ("split_literal", "REGEXP_SPLIT([sku], '-')", True),
        ("split_literal", "'op:split': unavailable", True),
        ("split_literal", "plastic", False),
        ("date_formats", "TO_DATE([d], 'yyyy-MM-dd')", True),
        ("date_formats", "STR_TO_TIME([d], '%Y-%m-%d')", True),
        ("date_formats", "'op:to_date': unavailable", True),
        ("functional_dependency_first_last", "FIRST([c])", True),
        ("functional_dependency_first_last", "LAST([c])", True),
        ("functional_dependency_first_last", "USING ([country])", True),
        ("functional_dependency_first_last", "'agg:first': unavailable", True),
        ("functional_dependency_first_last", "'agg:last': unavailable", True),
        ("functional_dependency_first_last", "last statement", False),
        ("aggregates_having", "HAVING [nb_orders] > '1'", True),
        ("aggregates_having", "behaving normally", False),
    ],
)
def test_refusal_patterns_are_anchored(case_id, message, matches):
    assert bool(REFUSED_CASES[case_id].search(message)) is matches


@pytest.mark.parametrize(
    ("sql", "aliases"),
    [
        (
            "SELECT [country_code], COUNT_BIG([order_id]) AS [nb_orders] "
            "FROM [orders] GROUP BY [country_code] HAVING [nb_orders] > '1'",
            {"nb_orders"},
        ),
        (
            "SELECT [country_code], COUNT_BIG([order_id]) AS [nb_orders] "
            "FROM [orders] GROUP BY [country_code] "
            "HAVING COUNT_BIG([order_id]) > 1",
            set(),
        ),
    ],
)
def test_having_select_alias_detection(sql, aliases):
    statement = sqlglot.parse_one(sql, read="fabric")
    assert _having_select_aliases(statement) == aliases


def test_fabric_probe_classification_and_goldens_are_exhaustive():
    case_ids = {case.id for case in CASES}
    assert len(case_ids) == len(CASES)
    assert set(REFUSED_CASES) | RENDERED_CASE_IDS == case_ids
    assert set(REFUSED_CASES).isdisjoint(RENDERED_CASE_IDS)
    assert {path.name for path in GOLDEN_DIR.iterdir()} == {
        f"{case_id}.sql" for case_id in RENDERED_CASE_IDS
    }


def test_fabric_capability_report_explains_all_24_probe_cases():
    matrix_refusals = {
        "split_literal": {"op:split"},
        "date_formats": {"op:to_date"},
        "functional_dependency_first_last": {"agg:first", "agg:last"},
    }
    reports = {}
    for case in CASES:
        parsed = parse_to_ir(parse_schema(case.yaml))
        report = capability_report(parsed, "fabric")
        reports[case.id] = report
        refused = {
            key: status for key, status in report.items() if isinstance(status, Refused)
        }
        if case.id in matrix_refusals:
            assert set(refused) == matrix_refusals[case.id]
            assert all(status.reason for status in refused.values())
        elif case.id == "aggregates_having":
            assert refused == {}
            with pytest.raises(SqlCompilationError, match=r"\bHAVING\b"):
                compile_select(parsed, dialect="fabric")
        else:
            assert refused == {}

    assert len(reports) == 24
    assert set(reports) == {case.id for case in CASES}
