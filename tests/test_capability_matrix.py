"""Matrix completeness is independent of the explicit implementation rows."""

from dataclasses import FrozenInstanceError

import pytest

from skifer.core.capability_matrix import MATRIX, Conditional, Refused, Supported, capability
from skifer.core.capability_matrix import _DUCKDB_PROVEN, _KEYS
from skifer.core.dialect import TARGETS
from skifer.core.ir import VALID_JOIN_TYPES, _JOIN_TYPE_ALIASES
from skifer.core.ir import parse_to_ir
from skifer.core.op_catalog import AGGREGATE_FUNCTIONS, COLUMN_OPS, FILTER_OPERATORS
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import SqlCompilationError, capability_report, compile_select
from tests.parity.test_fabric_render_probe import REFUSED_CASES, RENDERED_CASE_IDS
from tests.parity.test_three_way_parity import CASES, _yaml

ALL_KEYS = (
    {f"filter:{key}" for key in FILTER_OPERATORS}
    | {"window:row_number", "join:composite_keys", "join:cardinality_check"}
    | {"calc:division", "op:calendar_period"}
    | {f"op:{key}" for key in COLUMN_OPS}
    | {f"agg:{key}" for key in AGGREGATE_FUNCTIONS}
    | {f"join:{key}" for key in VALID_JOIN_TYPES | set(_JOIN_TYPE_ALIASES.values())}
)


@pytest.mark.parametrize("target", TARGETS)
def test_catalog_drift_guard(target):
    assert set(MATRIX) == set(TARGETS)
    assert set(MATRIX[target]) == ALL_KEYS | VALUE_KEYS


def test_duckdb_supported_keys_are_explicitly_proven():
    assert _DUCKDB_PROVEN <= _KEYS
    assert {
        key for key, status in MATRIX["duckdb"].items() if isinstance(status, Supported)
    } == _DUCKDB_PROVEN


def test_first_is_conditional_on_duckdb_and_refused_on_snowflake():
    assert capability("duckdb", "agg:first").kind == "conditional"
    assert capability("snowflake", "agg:first").kind == "refused"


@pytest.mark.parametrize("target,key", [("oracle", "agg:sum"), ("duckdb", "sum")])
def test_unknown_target_or_key_is_explicit(target, key):
    with pytest.raises(KeyError, match="Unknown capability"):
        capability(target, key)


def test_statuses_have_reasons_and_databricks_is_supported():
    for entries in MATRIX.values():
        for status in entries.values():
            assert type(status) in {Supported, Conditional, Refused}
            if isinstance(status, (Conditional, Refused)):
                assert status.reason
    assert all(isinstance(s, Supported) and s.reason == "" for s in MATRIX["databricks"].values())


@pytest.mark.parametrize("status", [Supported(), Conditional("pending"), Refused("unsafe")])
def test_status_is_frozen(status):
    with pytest.raises(FrozenInstanceError):
        status.kind = "unknown"


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_explicit_conditional_reasons(target):
    reasons = {
        "op:split": "Spark split() takes a regex, the target splits on a literal separator",
        "op:to_date": "date format strings differ between Spark and the target",
        "op:cast": (
            "type names are rendered by sqlglot; cast failure semantics are unverified until parity (Plan 46.6)"
        ),
    }
    if target == "duckdb":
        reasons = {
            "op:cast": (
                'TRY_CAST on DuckDB: a double->int cast truncates on Spark but rounds on DuckDB, and '
                'an unconvertible value raises on Spark (ANSI) but yields NULL on DuckDB; parity '
                'proven for casts only (numeric text->double, integer->string, '
                'decimal->double)'
            ),
            "op:split": (
                'both engines split on a regex (Spark split, DuckDB str_split_regex) and sqlglot '
                'shifts the 0-based index; parity proven for a literal separator only, Java and RE2 '
                'regex syntax diverge beyond that'
            ),
            "op:round": (
                'parity proven on DECIMAL; on DOUBLE, DuckDB 2 rounds the binary value '
                '(ROUND(2.675::DOUBLE, 2) = 2.67) while Spark rounds its decimal '
                'representation (2.68)'
            ),
            "op:to_date": (
                'sqlglot translates Java date tokens to strptime; parity proven for yyyy-MM-dd and '
                'dd/MM/yyyy only'
            ),
            "agg:avg": (
                'AVG over DECIMAL yields DECIMAL(p+4,s+4) on Spark and DOUBLE on DuckDB; parity proven '
                'over DOUBLE inputs only'
            ),
            "agg:first": (
                'order-dependent without ORDER BY; parity proven only when every group holds a single '
                'non-null distinct value'
            ),
            "agg:last": (
                'order-dependent without ORDER BY; parity proven only when every group holds a single '
                'non-null distinct value'
            ),
            "agg:approx_count_distinct": (
                'approximate algorithms differ by engine; parity proven exact on the canonical dataset '
                '(at most 2 distinct values per group on the canonical dataset)'
            ),
        }
    for key, reason in reasons.items():
        assert capability(target, key) == Conditional(reason)


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
@pytest.mark.parametrize("key", ["filter:sql", "op:expr"])
def test_raw_sql_is_refused(target, key):
    assert capability(target, key) == Refused(
        "raw SQL fragments are authored in Spark SQL and are not rendered for another target"
    )


def test_matrix_targets_are_read_only():
    with pytest.raises(TypeError):
        MATRIX["duckdb"] = {}


@pytest.mark.parametrize("target", TARGETS)
def test_matrix_entries_are_read_only(target):
    with pytest.raises(TypeError):
        MATRIX[target]["op:cast"] = Supported()


def test_snowflake_has_no_executed_parity_even_with_a_connector():
    assert {key for key, status in MATRIX["snowflake"].items() if isinstance(status, Supported)} == {
        "window:row_number",
    }
    special = {"op:split", "op:to_date", "op:cast", "literal:decimal_text"}
    for key, status in MATRIX["snowflake"].items():
        if isinstance(status, Conditional) and key not in special:
            assert status.reason == "parity not executed against a Snowflake account"


def test_fabric_has_exactly_the_motivated_statuses_without_supported_capabilities():
    expected = Conditional("parity not executed against a Fabric Warehouse")
    base = expected
    refused = {
        "calc:division": Refused("T-SQL integer division truncates when both operands are integers"),
        "filter:sql": Refused(
            "raw SQL fragments are authored in Spark SQL and are not rendered for another target"
        ),
        "op:expr": Refused(
            "raw SQL fragments are authored in Spark SQL and are not rendered for another target"
        ),
        "op:split": Refused(
            "T-SQL has no indexable SPLIT scalar function; STRING_SPLIT is a table-valued function"
        ),
        "op:to_date": Refused(
            "sqlglot renders every Skifer to_date format through STR_TO_TIME, which the Fabric guard refuses"
        ),
        "agg:first": Refused(
            "T-SQL has no FIRST/LAST aggregate, and the result would be non-deterministic without ORDER BY"
        ),
        "agg:last": Refused(
            "T-SQL has no FIRST/LAST aggregate, and the result would be non-deterministic without ORDER BY"
        ),
        "literal:like_backslash": Refused(
            "'\\' is a LIKE escape on Spark and a literal character on the target"
        ),
    }
    conditional = {
        "window:row_number": Conditional(
            "T-SQL range dans la même partition deux clés texte qui ne diffèrent que par des espaces finales"
        ),
        "op:bool": Conditional(
            "T-SQL has no BOOLEAN type; boolean literals render as CAST(1 AS BIT) or CAST(0 AS BIT)"
        ),
        "op:cast": Conditional(
            "TRY_CAST returns NULL where Spark ANSI raises; sqlglot maps type names, and the Fabric guard "
            "refuses DECIMAL or BINARY without parameters"
        ),
        "op:length": Conditional("T-SQL LEN ignores trailing spaces"),
        "op:round": Conditional(
            "Spark rounds a DOUBLE half-up on its decimal representation; T-SQL ROUND over FLOAT "
            "operates on the binary floating-point value"
        ),
        "agg:avg": Conditional("T-SQL AVG over an integer expression returns an integer"),
        "agg:sum": Conditional(
            "T-SQL SUM over an INT expression returns INT and raises on overflow; Spark returns BIGINT"
        ),
        "literal:decimal_text": Conditional(
            "T-SQL type precedence implicitly converts decimal-looking text according to the compared column type"
        ),
        "op:substring": Conditional(
            "in T-SQL, a start less than or equal to 0 does not follow Spark semantics: Spark treats 0 "
            "as 1 and a negative start from the end; the Fabric guard therefore requires a literal "
            "start greater than or equal to 1"
        ),
        "filter:like": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:not_like": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:contains": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:not_contains": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:starts_with": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:ends_with": Conditional(
            "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
            "'\\' conservatively because Spark patterns are not portable"
        ),
        "filter:equals": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:not_equals": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:greater_than": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:less_than": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:greater_than_equal": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:less_than_equal": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:in": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:not_in": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:between": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "filter:not_between": Conditional(
            "T-SQL pads the shorter string with trailing spaces before string comparisons"
        ),
        "agg:count_distinct": Conditional(
            "T-SQL COUNT(DISTINCT ...) treats values differing only by trailing spaces as equal"
        ),
        "agg:approx_count_distinct": Conditional(
            "APPROX_COUNT_DISTINCT uses an engine-specific approximate algorithm"
        ),
        "join:inner": Conditional(
            "ON supports different key names and simple composite-key projections; other USING joins are refused"
        ),
        "join:left": Conditional(
            "ON supports different key names and simple composite-key projections; other USING joins are refused"
        ),
        "join:right": Conditional(
            "same-named keys emit USING and are refused by the Fabric guard; differently named keys emit ON"
        ),
        "join:full": Conditional(
            "same-named keys emit USING and are refused by the Fabric guard; differently named keys emit ON"
        ),
        "join:left_semi": Conditional(
            "same-named keys emit USING and are refused by the Fabric guard; differently named keys render as WHERE EXISTS"
        ),
        "join:left_anti": Conditional(
            "same-named keys emit USING and are refused by the Fabric guard; differently named keys render as WHERE NOT EXISTS"
        ),
        "join:cross": Conditional(
            "sqlglot renders a keyless cross join as CROSS JOIN, without executed Warehouse parity"
        ),
    }

    assert MATRIX["fabric"]
    assert not any(isinstance(status, Supported) for status in MATRIX["fabric"].values())
    assert {
        key: status for key, status in MATRIX["fabric"].items() if status != base
    } == refused | conditional
    assert {
        key for key, status in MATRIX["fabric"].items() if isinstance(status, Refused)
    } == set(refused)
    assert {
        key for key, status in MATRIX["fabric"].items()
        if isinstance(status, Conditional) and status != base
    } == set(conditional)


def test_fabric_having_measure_alias_is_a_named_guard_gap_not_a_capability():
    grouped_having = parse_to_ir(parse_schema(_yaml(
        aggregate={
            "group_by": ["country"],
            "measures": [["order_id", "nb_orders", "count"]],
            "having": ["country:equals:FR"],
        },
    )))
    alias_having = parse_to_ir(parse_schema(_yaml(
        aggregate={
            "group_by": ["country"],
            "measures": [["order_id", "nb_orders", "count"]],
            "having": ["nb_orders:greater_than:1"],
        },
    )))

    assert "HAVING" in compile_select(grouped_having, dialect="fabric")
    assert not any(
        isinstance(status, Refused)
        for status in capability_report(grouped_having, "fabric").values()
    )
    assert not any(
        isinstance(status, Refused)
        for status in capability_report(alias_having, "fabric").values()
    )
    with pytest.raises(
        SqlCompilationError,
        match="HAVING cannot reference a SELECT alias for target 'fabric'",
    ):
        compile_select(alias_having, dialect="fabric")


def test_fabric_capability_report_explains_all_24_probe_cases():
    named_guard_constructions = {"aggregates_having": "HAVING"}
    rendered_case_ids = set()
    refused_case_ids = set()

    for case in CASES:
        parsed = parse_to_ir(parse_schema(case.yaml))
        refused = {
            key: status
            for key, status in capability_report(parsed, "fabric").items()
            if isinstance(status, Refused)
        }
        try:
            compile_select(parsed, dialect="fabric")
        except SqlCompilationError as error:
            message = str(error)
            explained_by_matrix = any(key in message for key in refused)
            guard = named_guard_constructions.get(case.id)
            explained_by_guard = guard is not None and guard in message
            assert explained_by_matrix or explained_by_guard, (case.id, message, refused)
            refused_case_ids.add(case.id)
        else:
            assert refused == {}, case.id
            rendered_case_ids.add(case.id)

    assert len(CASES) == 24
    assert refused_case_ids == set(REFUSED_CASES)
    assert rendered_case_ids == RENDERED_CASE_IDS


# --- Plan 47.5: value-conditioned keys --------------------------------------------------

#: Declared by hand, like the matrix itself: these keys come from a filter *value*,
#: not from op_catalog, so the drift guard must name them explicitly.
VALUE_KEYS = {"literal:decimal_text", "literal:like_backslash"}


def test_value_keys_are_declared_in_the_literal_space():
    assert VALUE_KEYS <= _KEYS
    assert {key for key in _KEYS if key.startswith("literal:")} == VALUE_KEYS
    assert VALUE_KEYS.isdisjoint(ALL_KEYS)
    assert VALUE_KEYS.isdisjoint(_DUCKDB_PROVEN)


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_value_keys_statuses(target):
    assert capability("databricks", "literal:decimal_text") == Supported()
    assert capability("databricks", "literal:like_backslash") == Supported()
    assert capability(target, "literal:decimal_text") == Conditional(
        "compared to an integer column, Spark (ANSI) raises and the target rounds"
    )
    assert capability(target, "literal:like_backslash") == Refused(
        "'\\' is a LIKE escape on Spark and a literal character on the target"
    )


def test_preflight_round_acceptance_is_local_to_one_call():
    from unittest.mock import Mock

    from skifer.core.connector import ConnectorCapabilities
    from skifer.core.pipeline import preflight

    connector = Mock()
    connector.capabilities = ConnectorCapabilities("duckdb", ())
    connector.resolve_fqn.side_effect = str
    parsed = parse_to_ir(parse_schema("""
tables: [{name: orders, alias: ord}]
select_final: [[amount, amount, ["round:2"]]]
"""))
    before = {target: {key: (s.kind, s.reason) for key, s in row.items()}
              for target, row in MATRIX.items()}
    reason = before["duckdb"]["op:round"][1]
    expected = (f"Conditional capability 'op:round' on 'duckdb': {reason}",)
    first = preflight(parsed, connector, action="compile")
    assert first.blocking == expected
    assert first.sql is None
    accepted = preflight(parsed, connector, action="compile", accepted_conditions=("op:round",))
    assert accepted.ok and accepted.sql == compile_select(parsed, dialect="duckdb")
    assert accepted.conditions == {"op:round": reason}
    assert {target: {key: (s.kind, s.reason) for key, s in row.items()}
            for target, row in MATRIX.items()} == before
    assert preflight(parsed, connector, action="compile").blocking == expected
    for call in connector.mock_calls:
        assert call[0] == "resolve_fqn"
