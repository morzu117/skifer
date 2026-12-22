"""Executed cases are the only promotion evidence for the DuckDB capability matrix."""

from dataclasses import dataclass, field

import pytest
import yaml

from skifer.core.capability_matrix import MATRIX, Conditional, Refused, Supported, capability
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import SqlCompilationError, compile_select, used_capabilities
from tests.parity.harness import assert_three_way


CAST = (
    "TRY_CAST on DuckDB: a double->int cast truncates on Spark but rounds on DuckDB, "
    "and an unconvertible value raises on Spark (ANSI) but yields NULL on DuckDB; "
    "parity proven for casts only (numeric text->double, integer->string, decimal->double)"
)
SPLIT = (
    "both engines split on a regex (Spark split, DuckDB str_split_regex) and sqlglot shifts "
    "the 0-based index; parity proven for a literal separator only, Java and RE2 regex syntax "
    "diverge beyond that"
)
TO_DATE = "sqlglot translates Java date tokens to strptime; parity proven for yyyy-MM-dd and dd/MM/yyyy only"
AVG = (
    "AVG over DECIMAL yields DECIMAL(p+4,s+4) on Spark and DOUBLE on DuckDB; "
    "parity proven over DOUBLE inputs only"
)
ROUND = (
    "parity proven on DECIMAL; on DOUBLE, DuckDB 2 rounds the binary value "
    "(ROUND(2.675::DOUBLE, 2) = 2.67) while Spark rounds its decimal representation (2.68)"
)
FIRST_LAST = (
    "order-dependent without ORDER BY; parity proven only when every group holds "
    "a single non-null distinct value"
)
DECIMAL_TEXT = "compared to an integer column, Spark (ANSI) raises and the target rounds"
APPROX = (
    "approximate algorithms differ by engine; parity proven exact on the canonical dataset "
    "(at most 2 distinct values per group on the canonical dataset)"
)


@dataclass(frozen=True)
class ParityCase:
    id: str
    yaml: str
    condition: dict[str, str] = field(default_factory=dict)


def _yaml(*, table=None, **parts):
    return yaml.safe_dump({"tables": [table or {"name": "orders", "alias": "ord"}], **parts})


CHECKED_JOIN = ParityCase("checked_composite", yaml.safe_dump({
    "tables": [{"name": "orders", "alias": "a"}, {"name": "customers", "alias": "b"}],
    "join": [{"table_from": "a", "table_to": "b", "type": "inner",
              "keys": [["customer_id", "customer_id"], ["country", "cust_country"]],
              "cardinality": "many_to_one", "check": "required"}],
    "select_final": [["order_id", "order_id"], ["name", "name"]],
}))


def test_checked_composite_three_way(parity_spark, duck):
    assert_three_way(parity_spark, duck, CHECKED_JOIN.yaml)


RANK_CASES = [
    ParityCase(f"keep_rank_{k}", _yaml(
        table={"name": "rank_events", "alias": "ev"},
        where_groups=[["cycle:less_than:99"]],
        add_columns=[["tick", "event_time"]],
        keep_rank={"partition_by": ["ticker"], "order_by": [["event_time", "desc"]],
                   "tiebreak": [["cycle", "asc"]], "k": k},
        select_final=[["ticker", "ticker"], ["cycle", "cycle"]],
    ))
    for k in (1, 2)
]


@pytest.mark.parametrize("case,expected", list(zip(RANK_CASES, [
    [(1, "A"), (6, "A ")], [(9, "A")],
])), ids=["last", "penultimate"])
def test_keep_rank_three_way(parity_spark, duck, case, expected):
    outcome = assert_three_way(parity_spark, duck, case.yaml)
    assert outcome.rows_dataframe == expected


def test_atlas_daily_last_scores_three_way(parity_spark, duck):
    import json
    from tests.parity.dataset import ATLAS_LAST_VALUE

    pipeline = _yaml(
        table={"name": "atlas_scores", "alias": "s"},
        add_columns=[["scored_at", "day", ["substring:1,10"]]],
        keep_rank={"partition_by": ["ticker", "day"], "order_by": [["scored_at", "desc"]],
                   "tiebreak": [["cycle_id", "asc"]]},
        aggregate={"group_by": ["day"], "measures": [
            ["score", "avg_last_score", "avg"], ["ticker", "tickers_scored", "count_distinct"],
        ]},
    )
    outcome = assert_three_way(parity_spark, duck, pipeline)
    expected = json.loads((ATLAS_LAST_VALUE / "expected.json").read_text())["by_day"]
    assert outcome.columns == ("avg_last_score", "day", "tickers_scored")
    assert set(expected) == {day for _, day, _ in outcome.rows_dataframe}
    for avg, day, count in outcome.rows_dataframe:
        assert float(avg) == pytest.approx(expected[day]["avg_last_score"])
        assert count == expected[day]["tickers_scored"]


CALC_CASES = [
    ParityCase("calc_large_integer", _yaml(
        table={"name": "orders", "alias": "ord", "fields": [["order_id", "a"]]},
        select_final=[["a", "out", ["calc:a + 9223372036854775808"]]],
    )),
    ParityCase("calc_product", _yaml(select_final=[["order_id", "out", ["calc:-(amount + 1) * 2"]]])),
    ParityCase("calc_quotient", _yaml(select_final=[["order_id", "out", ["calc:order_id / 2"]]]), {
        "calc:division": "fractional parity for nonzero divisors; DuckDB uses IEEE infinity/NaN at zero and Spark ANSI raises",
    }),
    ParityCase("bool_literal", _yaml(select_final=[["order_id", "out", ["bool:true"]]])),
]


@pytest.mark.parametrize("case", CALC_CASES, ids=lambda case: case.id)
def test_calc_bool_three_way_parity(parity_spark, duck, case):
    assert_three_way(parity_spark, duck, case.yaml)


CASES = [
    ParityCase("comparison_filters", _yaml(
        table={"name": "orders", "alias": "ord", "filter": [
            "status:equals:DONE", "country:not_equals:IT", "order_id:greater_than:1",
            "order_id:less_than:29", "amount:greater_than_equal:0", "amount:less_than_equal:100",
        ]}, select_final=[["order_id", "order_id"], ["amount", "amount"]],
    )),
    ParityCase("membership_ranges_groups", _yaml(
        table={"name": "orders", "alias": "ord", "filter_groups": [
            ["country:in:FR,DE", "amount:between:0,100"],
            ["country:not_in:FR,DE", "amount:not_between:0,10"],
        ]}, select_final=[["order_id", "order_id"], ["amount", "amount"]],
    )),
    ParityCase("text_filters", _yaml(
        table={"name": "orders", "alias": "ord", "filter": [
            "sku:contains:123", "sku:not_contains:456", "sku:starts_with:AB",
            "sku:ends_with:X", "sku:like:AB%", "sku:not_like:CD%",
        ]}, select_final=[["order_id", "order_id"], ["sku", "sku"]],
    )),
    ParityCase("nulls_where_groups", _yaml(
        table={"name": "orders", "alias": "ord", "quality_checks": {"drop_nulls_in": ["amount"]}},
        where=["order_id:greater_than:2"],
        where_groups=[["note:is_null"], ["note:is_not_null", "country:equals:FR"]],
        select_final=[["order_id", "order_id"], ["note", "note"]],
    )),
    ParityCase("text_ops_fields", _yaml(
        table={"name": "orders", "alias": "ord", "fields": [
            ["order_id", "order_id"], ["note", "note", ["trim"]],
        ]},
        select_final=[["order_id", "order_id"], ["note", "upper_note", ["upper"]],
                      ["note", "lower_note", ["lower"]], ["note", "size", ["length"]],
                      ["note", "prefix", ["substring:1,2"]],
                      ["note", "middle", ["substring:4,3"]]],
    )),
    ParityCase("numeric_ops", _yaml(select_final=[
        ["order_id", "order_id"], ["amount", "rounded_2", ["round:2"]],
        ["amount", "rounded_0", ["round:0"]], ["amount", "absolute", ["abs"]],
        ["amount", "ceiling", ["ceil"]], ["amount", "filled", ["nvl:0"]],
        ["amount", "coalesced", ["coalesce:0"]],
    ]), {"op:round": ROUND}),
    ParityCase("bounded_casts", _yaml(
        table={"name": "orders", "alias": "ord", "fields": [
            ["order_id", "order_id"], ["order_id", "numeric_text", ["cast:string"]],
            ["amount", "amount"],
        ]}, select_final=[["numeric_text", "number", ["cast:double"]],
                         ["order_id", "text", ["cast:string"]],
                         ["amount", "double_amount", ["cast:double"]]],
    ), {"op:cast": CAST}),
    ParityCase("split_literal", _yaml(select_final=[
        ["order_id", "order_id"], ["sku", "prefix", ["split:-,0"]],
        ["sku", "number", ["split:-,1"]],
    ]), {"op:split": SPLIT}),
    ParityCase("date_formats", _yaml(select_final=[
        ["order_id", "order_id"], ["order_date", "original"],
        ["order_date_text", "iso_date", ["to_date:yyyy-MM-dd"]],
        ["order_date_fr", "fr_date", ["to_date:dd/MM/yyyy"]],
    ]), {"op:to_date": TO_DATE}),
    ParityCase("conditional_compact", _yaml(select_final=[
        ["order_id", "order_id"],
        ["amount", "magnitude", ["when:less_than:0", "then:abs", "else:col:amount"]],
        ["note", "label", ["when:is_not_null", "then:upper", "else:lit:missing"]],
    ])),
    ParityCase("conditional_mapping_add_columns", _yaml(add_columns=[
        {"source": "amount", "target": "rounded", "ops": [
            {"when": "greater_than:0", "then": "round:2"}, {"else": "lit:0"},
        ]},
        {"source": "note", "target": "label", "ops": [
            {"when": "is_not_null", "then": "lower"}, {"else": "lit:missing"},
        ]},
    ], keep_all_columns=True), {"op:round": ROUND}),
    ParityCase("aggregates_having", _yaml(
        add_columns=[["country", "country_code", ["upper"]]],
        aggregate={"group_by": ["country_code"], "measures": [
            ["amount", "total", "sum"], ["amount", "minimum", "min"],
            ["amount", "maximum", "max"], ["order_id", "nb_orders", "count"],
            ["*", "nb_rows", "count"], ["customer_id", "customers", "count_distinct"],
            ["amount", "distinct_total", "sum_distinct"],
        ], "having": ["nb_orders:greater_than:1"]},
    )),
    ParityCase("double_statistics", _yaml(aggregate={
        "group_by": ["country"], "measures": [
            ["unit_price", "mean", "avg"],
        ],
    }), {"agg:avg": AVG}),
    ParityCase("double_dispersion", _yaml(aggregate={
        "group_by": ["country"], "measures": [
            ["unit_price", "stdev", "stddev"], ["unit_price", "variance", "variance"],
        ],
    })),
    ParityCase("functional_dependency_first_last", yaml.safe_dump({
        "tables": [{"name": "orders", "alias": "ord"}, {"name": "countries", "alias": "cty"}],
        "join": [{"table_from": ["ord", "country"], "table_to": ["cty", "country"], "type": "inner"}],
        "aggregate": {"group_by": ["country"], "measures": [
            ["country_name", "first_name", "first"], ["country_name", "last_name", "last"],
        ]},
    }), {"agg:first": FIRST_LAST, "agg:last": FIRST_LAST}),
    ParityCase("approx_distinct_small_cardinality", _yaml(aggregate={
        "group_by": ["country"], "measures": [["customer_id", "customers", "approx_count_distinct"]],
    }), {"agg:approx_count_distinct": APPROX}),
    # Plan 47.5: the condition holds — decimal text compared to DOUBLE / DECIMAL columns.
    ParityCase("decimal_text_on_non_integer_columns", _yaml(
        table={"name": "orders", "alias": "ord", "filter": [
            "unit_price:greater_than:0.75", "amount:less_than_equal:50.5",
        ]}, select_final=[["order_id", "order_id"], ["unit_price", "unit_price"]],
    ), {"literal:decimal_text": DECIMAL_TEXT}),
]

for _join_type in ("inner", "left", "right", "full", "cross", "left_semi", "left_anti"):
    _schema = {
        "tables": [{"name": "orders", "alias": "ord"}, {
            "name": "customers", "alias": "cust", "fields": [
                ["customer_id", "cust_id"], ["name", "name"], ["segment", "segment"],
            ],
        }],
        "join": [{"table_from": ["ord", "customer_id"], "table_to": ["cust", "cust_id"],
                  "type": _join_type}],
        "select_final": [["order_id", "order_id"], ["customer_id", "customer_id"]],
    }
    if _join_type == "cross":
        _schema["join"] = [{"table_from": "ord", "table_to": "cust", "type": "cross"}]
    if _join_type not in {"left_semi", "left_anti"}:
        _schema["select_final"].extend([["name", "customer_name"], ["segment", "segment"]])
    CASES.append(ParityCase(f"join_{_join_type}", yaml.safe_dump(_schema)))


DUPLICATE_NULLS = ParityCase("duplicate_nulls", _yaml(
    table={"name": "orders", "alias": "ord", "filter": ["country:is_null"]},
    select_final=[["country", "country"]],
))
INTEGER_SUM = ParityCase("integer_sum", _yaml(aggregate={
    "group_by": ["country"], "measures": [["order_id", "total_ids", "sum"]],
}))


def test_duplicate_nulls_three_way(parity_spark, duck):
    outcome = assert_three_way(parity_spark, duck, DUPLICATE_NULLS.yaml)
    assert outcome.rows_dataframe == [(None,)] * 6


REFUSED_CASES = [
    ("filter:sql", _yaml(table={"name": "orders", "alias": "ord", "filter": ["amount:sql:amount > 0"]},
                         select_final=[["order_id", "order_id"]])),
    ("op:expr", _yaml(select_final=[["amount", "doubled", ["expr:amount * 2"]]])),
    # Plan 47.5
    ("literal:like_backslash", _yaml(
        table={"name": "orders", "alias": "ord", "filter": ["sku:like:AB\\-%"]},
        select_final=[["order_id", "order_id"]],
    )),
]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.id)
def test_three_way_parity(parity_spark, duck, case):
    assert_three_way(parity_spark, duck, case.yaml)


@pytest.mark.parametrize(
    "column,operator,compact_value,entry_value",
    FILTER_FORM_CASES :=
    [
        ("text_value", "less_than", "10", 10),
        ("numeric_value", "less_than", "10", 10),
        ("bool_value", "equals", "true", True),
    ],
)
def test_filter_forms_agree_across_dialects(
    parity_spark, duck, column, operator, compact_value, entry_value
):
    forms = filter_forms(column, operator, compact_value, entry_value)
    _assert_filter_forms(parity_spark, duck, column, forms)


@pytest.mark.parametrize("column,operator,value,expected", [
    ("customer_id", "greater_than", 6.5, {7, 8, 99}),
    ("unit_price", "greater_than", 0.75, None),
    ("amount", "less_than_equal", 50.5, None),
])
def test_entry_decimal_agrees_across_dialects(parity_spark, duck, column, operator, value, expected):
    """Issue #83: a YAML decimal stays numeric, so an integer column is not rounded."""
    outcome = assert_three_way(parity_spark, duck, _yaml(
        table={"name": "orders", "alias": "ord", "filter": [
            {"column": column, "operator": operator, "value": value},
        ]}, select_final=[[column, column]],
    ))
    assert outcome.rows_dataframe
    if expected is not None:
        assert {row[0] for row in outcome.rows_dataframe} == expected


def filter_forms(column, operator, compact_value, entry_value):
    forms = [
        [f"{column}:{operator}:{compact_value}"],
        [{"column": column, "operator": operator, "value": entry_value}],
        {column: {operator: entry_value}},
    ]
    return forms


def _assert_filter_forms(parity_spark, duck, column, forms):
    outcomes = [
        assert_three_way(
            parity_spark,
            duck,
            _yaml(
                table={"name": "filter_values", "alias": "fv", "filter": form},
                select_final=[["id", "id"], [column, column]],
            ),
        )
        for form in forms
    ]

    assert outcomes[1].rows_dataframe == outcomes[0].rows_dataframe
    assert outcomes[2].rows_dataframe == outcomes[0].rows_dataframe
    if column == "bool_value":
        assert "'true'" in outcomes[1].sql_spark
        assert "'true'" in outcomes[1].sql_duckdb


@pytest.mark.parametrize("key,yaml_text", REFUSED_CASES, ids=[key for key, _ in REFUSED_CASES])
def test_refused_capability_raises(key, yaml_text):
    parsed = parse_to_ir(parse_schema(yaml_text, allow_raw_sql=True))
    assert key in used_capabilities(parsed)
    with pytest.raises(SqlCompilationError, match=key):
        compile_select(parsed, dialect="duckdb", allow_raw_sql=True)


FABRIC_REFUSED_CASES = [
    *REFUSED_CASES,
    ("op:split", _yaml(select_final=[["sku", "prefix", ["split:-,0"]]])),
    ("op:to_date", _yaml(select_final=[
        ["order_date_text", "parsed_date", ["to_date:yyyy-MM-dd"]],
    ])),
    ("agg:first", _yaml(aggregate={
        "group_by": ["country"], "measures": [["country_name", "name", "first"]],
    })),
    ("agg:last", _yaml(aggregate={
        "group_by": ["country"], "measures": [["country_name", "name", "last"]],
    })),
]


@pytest.mark.parametrize(
    "key,yaml_text", FABRIC_REFUSED_CASES, ids=[key for key, _ in FABRIC_REFUSED_CASES]
)
def test_fabric_refused_capability_raises_with_its_key(key, yaml_text):
    parsed = parse_to_ir(parse_schema(yaml_text, allow_raw_sql=True))
    assert key in used_capabilities(parsed)
    with pytest.raises(SqlCompilationError, match=key):
        compile_select(parsed, dialect="fabric", allow_raw_sql=True)


def test_duckdb_matrix_is_backed_by_executed_parity():
    """No Spark session: derive coverage from the same cases the execution test runs."""
    exercised, conditioned = set(), set()
    for case in CASES:
        keys = used_capabilities(parse_to_ir(parse_schema(case.yaml)))
        assert set(case.condition) <= keys, case.id
        for key in keys:
            status = capability("duckdb", key)
            assert not isinstance(status, Refused), (case.id, key)
            if isinstance(status, Conditional):
                assert case.condition.get(key) == status.reason, (case.id, key)
            else:
                assert key not in case.condition, (case.id, key)
        exercised.update(keys)
        conditioned.update(case.condition)
    for case in (*CALC_CASES, *RANK_CASES, CHECKED_JOIN):
        keys = used_capabilities(parse_to_ir(parse_schema(case.yaml)))
        assert case.condition == {
            key: capability("duckdb", key).reason for key in keys
            if isinstance(capability("duckdb", key), Conditional)
        }
        assert all(not isinstance(capability("duckdb", key), Refused) for key in keys)
        exercised.update(keys)
        conditioned.update(case.condition)
    from tests.test_calendar_period import revenue_pipeline
    exercised.update(used_capabilities(revenue_pipeline()))
    refused = {key for key, _ in REFUSED_CASES}
    supported = {key for key, status in MATRIX["duckdb"].items() if isinstance(status, Supported)}
    conditional = {key for key, status in MATRIX["duckdb"].items() if isinstance(status, Conditional)}
    assert supported <= exercised
    assert supported.isdisjoint(conditioned)
    assert conditional == conditioned
    assert refused == {key for key, status in MATRIX["duckdb"].items() if isinstance(status, Refused)}
    assert supported | conditioned | refused == set(MATRIX["duckdb"])
    assert supported.isdisjoint(refused) and conditioned.isdisjoint(refused)
    assert len(MATRIX["duckdb"]) == 67


def test_declared_schema_reports_missing_typed_column():
    from types import SimpleNamespace
    from tests.parity.harness import _assert_declared_schema

    declaration = _yaml(select_final=[["amount", "total", ["cast:double"]]])
    spark_result = SimpleNamespace(dtypes=[("total", "double")])
    with pytest.raises(AssertionError) as error:
        _assert_declared_schema(declaration, spark_result, spark_result, [("amount", "DOUBLE")])
    assert "DuckDB missing column 'total'; present columns: ['amount']" in str(error.value)


def test_keep_rank_uses_replaced_columns_in_order_and_projection(parity_spark, duck):
    pipeline = _yaml(
        table={"name": "rank_events", "alias": "ev"},
        where=["cycle:less_than:99"],
        add_columns=[["cycle", "rev", ["calc:-cycle"]], ["rev", "tick"]],
        keep_rank={"partition_by": ["ticker"], "order_by": [["tick", "desc"]],
                   "tiebreak": [["cycle", "asc"]]},
        select_final=[["tick", "chosen", ["when:is_not_null", "then:col:rev", "else:lit:0"]],
                      ["cycle", "value", ["calc:rev + tick"]]],
    )
    assert assert_three_way(parity_spark, duck, pipeline).rows_dataframe == [(-1, -2), (-6, -12)]


def test_keep_rank_unknown_column_resolves_at_execution(parity_spark, duck, monkeypatch):
    import duckdb
    from pyspark.errors import AnalysisException
    from skifer.core.spark_backend import SparkBackend
    from tests.parity.test_divergences import _isolated_spark_loggers
    from tests.test_sql_compiler import _make_engine

    schema = parse_schema(_yaml(
        table={"name": "rank_events", "alias": "ev"},
        keep_rank={"partition_by": ["ticker"], "order_by": [["missing_tick", "desc"]],
                   "tiebreak": [["cycle", "asc"]]},
        select_final=[["cycle", "cycle"]],
    ))
    parsed = parse_to_ir(schema)
    with monkeypatch.context() as loggers:
        _isolated_spark_loggers(loggers)
        with pytest.raises(AnalysisException, match="missing_tick"):
            _make_engine(SparkBackend(spark=parity_spark, is_local=True)).process_schema(schema)
        with pytest.raises(AnalysisException, match="missing_tick"):
            parity_spark.sql(compile_select(parsed))
    with pytest.raises(duckdb.BinderException, match="missing_tick"):
        duck.execute(compile_select(parsed, dialect="duckdb"))


def test_rank_helper_is_hidden_from_a_legacy_spark_projection(parity_spark, monkeypatch):
    from pyspark.errors import AnalysisException
    from tests.parity.test_divergences import _isolated_spark_loggers

    def execute(expression):
        schema = _yaml(
            table={"name": "rank_events", "alias": "ev"},
            where=["cycle:less_than:99"],
            keep_rank={"partition_by": ["ticker"], "order_by": [["tick", "desc"]],
                       "tiebreak": [["cycle", "asc"]]},
            select_final=[["tick", "value", [f"expr:{expression}"]]],
        )
        parsed = parse_to_ir(parse_schema(schema, allow_raw_sql=True))
        return parity_spark.sql(compile_select(parsed, allow_raw_sql=True))

    assert sorted(row.value for row in execute("cycle + 1").collect()) == [2, 7]
    with monkeypatch.context() as loggers:
        _isolated_spark_loggers(loggers)
        with pytest.raises(AnalysisException, match="_skifer_keep_rank"):
            execute("_skifer_keep_rank")
