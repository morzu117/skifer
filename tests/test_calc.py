"""Plan 50.13 A: load-time grammar and executed Spark value semantics."""
import argparse
from contextlib import ExitStack
import logging
import math

import jsonschema
import pytest
import yaml

from skifer.cli import run_lint
from skifer.core.authoring_policy import check_authoring
from skifer.core.ir import parse_to_ir
from skifer.core.json_schema import generate_json_schema
from skifer.core.schema_loader import parse_schema
from skifer.core.spark_backend import SparkBackend
from skifer.core.sql_compiler import SqlCompilationError, compile_select
from tests.test_sql_compiler import _make_engine


def pipeline(*ops):
    return yaml.safe_dump({
        "tables": [{"name": "calc_inputs", "alias": "c"}],
        "select_final": [["amount", "out", list(ops)]],
    })


VALID = [
    ("amount * 1.2", 12), ("amount - cost", 7), ("amount * (1 - margin_rate)", 7.5),
    ("-amount", -10), ("(a + b) / 2", 2.5),
]


@pytest.mark.parametrize("expr,valid", [
    *((expr, True) for expr, _ in VALID),
    ("1" + " " * 511, True), ("(" * 32 + ".5" + ")" * 32, True),
    ("-" * 32 + "12", True), ("a+" * 32 + "a", True),
    *((expr, False) for expr in [
        "", "   ", "a@b", "'1'", '"a"', "f(a)", "a % b", "a ** b", "a || b",
        "a < b", "a = b", "(a", "a)", "1.", "1e2", "+2", "a b", "2 *", "é",
        "a+" * 33 + "a", "(" * 33 + "1" + ")" * 33, "-" * 33 + "a", "1" + " " * 512,
    ]),
])
def test_calc_grammar_is_closed(expr, valid):
    if valid:
        parse_schema(pipeline("calc:" + expr))
    else:
        with pytest.raises(ValueError, match=r"\[select_final\[0\]\.ops\[1\]\] calc:"):
            parse_schema(pipeline("abs", "calc:" + expr))


@pytest.mark.parametrize("ops", [
    ["BOOL:yes"], ["when:is_null", "then:bool:1", "else:bool:false"],
    [{"when": "is_null", "then": "bool:true"}, {"else": "bool:"}],
])
def test_bool_is_validated_at_load(ops):
    with pytest.raises(ValueError, match=r"\[select_final\[0\]\.ops\[\d\]\] bool:"):
        parse_schema(pipeline(*ops))


@pytest.fixture
def calc_inputs(spark):
    df = spark.createDataFrame([(10, 3, 0.25, 2, 3), (None,) * 5],
                               "amount int, cost int, margin_rate double, a int, b int")
    df.createOrReplaceTempView("calc_inputs")
    try:
        yield _make_engine(SparkBackend(spark=spark, is_local=True))
    finally:
        spark.catalog.dropTempView("calc_inputs")


def both(spark, engine, *ops):
    schema = parse_schema(pipeline(*ops))
    return (engine.process_schema(schema), spark.sql(compile_select(parse_to_ir(schema))))


@pytest.mark.parametrize("expr,expected", VALID)
def test_calc_matches_on_spark_and_sql(spark, calc_inputs, expr, expected):
    for frame in both(spark, calc_inputs, "calc:" + expr):
        assert [row.out for row in frame.orderBy("out").collect()] == [None, expected]


@pytest.mark.parametrize("ops,values,dtype", [
    (["BoOl:TrUe"], [True, True], "boolean"),
    (["when:is_null", "then:bool:true", "else:bool:FALSE"], [False, True], "boolean"),
    (["lit:true"], ["true", "true"], "string"),
])
def test_bool_literal_is_boolean(spark, calc_inputs, ops, values, dtype):
    for frame in both(spark, calc_inputs, *ops):
        assert frame.dtypes == [("out", dtype)]
        assert [row.out for row in frame.orderBy("out").collect()] == values


def test_calc_never_reaches_engine_verbatim(spark, calc_inputs, monkeypatch):
    from pyspark.sql import functions as F

    expr = "amount * (1 - margin_rate)"
    sql = compile_select(parse_to_ir(parse_schema(pipeline("calc:" + expr))))
    assert expr not in sql
    assert "(`amount` * (1 - `margin_rate`))" in sql
    monkeypatch.setattr(F, "expr", lambda *args: pytest.fail("unexpected F.expr"))
    assert both(spark, calc_inputs, "calc:" + expr)[0].collect()


def test_calc_division_by_zero(spark, calc_inputs):
    import duckdb
    from pyspark.errors import ArithmeticException

    parsed = parse_to_ir(parse_schema(pipeline("calc:1 / 0")))
    # Spark registers diagnostic loggers on failure. Leaving them registered
    # changes pytest's shared capture formatters when the next test starts.
    registry = logging.Logger.manager.loggerDict
    with ExitStack() as cleanup:
        for name in ("SQLQueryContextLogger", "DataFrameQueryContextLogger"):
            if name not in registry:
                cleanup.callback(registry.pop, name, None)
        for frame in both(spark, calc_inputs, "calc:1 / 0"):
            with pytest.raises(ArithmeticException, match="DIVIDE_BY_ZERO"):
                frame.collect()
    with duckdb.connect() as db:
        db.execute("CREATE TABLE calc_inputs AS SELECT 1 AS amount")
        for expr, expected in [("-1 / 0", -math.inf), ("1 / 0", math.inf), ("0 / 0", math.nan)]:
            query = parse_to_ir(parse_schema(pipeline("calc:" + expr)))
            result = db.execute(compile_select(query, dialect="duckdb")).fetchone()[0]
            assert math.isnan(result) if math.isnan(expected) else result == expected
    assert "1 / 0" in compile_select(parsed, dialect="snowflake")
    with pytest.raises(SqlCompilationError, match="calc:division.*integer division"):
        compile_select(parsed, dialect="fabric")


def test_calc_division_by_zero_spark_ansi_off(spark, calc_inputs):
    previous = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "false")
        for frame in both(spark, calc_inputs, "calc:1 / 0"):
            assert [row.out for row in frame.collect()] == [None, None]
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous)


def test_calc_and_bool_fabric_render():
    for op, fragment in [("calc:-(a + b) * (a - .5)", "[a] + [b]"),
                         ("bool:true", "CAST(1 AS BIT)")]:
        sql = compile_select(parse_to_ir(parse_schema(pipeline(op))), dialect="fabric")
        assert fragment in sql


def test_calc_bool_strict_authoring_and_lint(tmp_path):
    source = pipeline("when:is_null", "then:bool:true", "else:calc:amount * 2")
    jsonschema.validate(yaml.safe_load(source), generate_json_schema())
    assert not check_authoring(parse_to_ir(parse_schema(source)))
    (tmp_path / "config.yaml").write_text("environments: {}\n")
    scripts = tmp_path / "scripts" / "silver"
    scripts.mkdir(parents=True)
    (scripts / "calc.yaml").write_text(source)
    assert run_lint(argparse.Namespace(root=str(tmp_path), json=False)) == 0


def test_calc_flat_chain_depth_limit(monkeypatch):
    from unittest.mock import Mock
    from skifer.core import authoring_policy

    policy = Mock(wraps=authoring_policy.enforce_authoring)
    monkeypatch.setattr(authoring_policy, "enforce_authoring", policy)
    parse_schema(pipeline("calc:" + "+".join(["a"] * 33)))
    policy.assert_called_once()
    policy.reset_mock()
    with pytest.raises(ValueError, match=(
        r"\[select_final\[0\]\.ops\[0\]\] calc:.*"
        r"limited to 32 levels of nested operations; a flat a\+b\+\.\.\. chain counts one level per operator"
    )):
        parse_schema(pipeline("calc:" + "+".join(["a"] * 34)))
    policy.assert_not_called()


def _mixed_division_schema():
    source = yaml.safe_load(pipeline("expr:a / b"))
    source["select_final"][0][1] = "legacy"
    source["select_final"].append(["a", "native", ["calc:a / b"]])
    return parse_to_ir(parse_schema(yaml.safe_dump(source), allow_raw_sql=True))


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_mixed_division_refused_before_resolving_tables(target):
    from unittest.mock import Mock

    resolve = Mock()
    with pytest.raises(SqlCompilationError, match="op:expr"):
        compile_select(_mixed_division_schema(), resolve, allow_raw_sql=True, dialect=target)
    resolve.assert_not_called()


def test_duckdb_native_division_is_scoped_to_calc(monkeypatch):
    from skifer.core import sql_compiler
    from skifer.core.capability_matrix import Supported

    # Both historical revisions refuse op:expr on DuckDB. Isolate rendering
    # beneath that gate and compare the two projections to their historical SQL.
    capability = sql_compiler.capability
    monkeypatch.setattr(sql_compiler, "capability", lambda target, key: (
        Supported() if (target, key) == ("duckdb", "op:expr") else capability(target, key)
    ))
    sql = compile_select(_mixed_division_schema(), allow_raw_sql=True, dialect="duckdb")
    assert sql == (
        'WITH "c" AS (SELECT * FROM "calc_inputs") SELECT '
        '(a / NULLIF(b, 0)) AS "legacy", ("a" / "b") AS "native" FROM "c"'
    )


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_nested_calc_divisions_render_from_the_leaves(target):
    parsed = parse_to_ir(parse_schema(pipeline("calc:(a / b) / (b / a)")))
    assert '(("a" / "b") / ("b" / "a")) AS "out"' in compile_select(parsed, dialect=target)
