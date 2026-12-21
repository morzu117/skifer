import pytest
import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import compile_join_checks, compile_select


def pipeline(**options):
    return parse_schema(yaml.safe_dump({
        "tables": [{"name": "aa", "alias": "a"}, {"name": "bb", "alias": "b"}],
        "join": [{"table_from": "a", "table_to": "b", **options}],
        "keep_all_columns": True,
    }))


KEYS = [["month", "month"], ["entity", "entity"]]


@pytest.mark.parametrize("opts,error", [
    ({"keys": KEYS, "cardinality": "unique"}, "Unknown cardinality"),
    ({"keys": KEYS, "check": "none"}, "requires cardinality"),
    ({"keys": KEYS, "type": "cross"}, "cross"),
    ({"keys": [["a", "b"], ["c"]]}, "pairs"),
    ({"on_from": ["a", "b"], "on_to": ["x"]}, "lengths"),
])
def test_load_refusals(opts, error):
    with pytest.raises(ValueError, match=error):
        pipeline(**opts)


def test_many_to_many_cannot_require_an_empty_check():
    from skifer_duckdb import DuckDBConnector

    raw = pipeline(keys=KEYS, cardinality="many_to_many", check="none")
    assert compile_join_checks(parse_to_ir(raw)) == []
    raw["join"][0]["check"] = "required"
    with DuckDBConnector() as connector:
        with pytest.raises(ValueError, match="check: required exige au moins un côté one"):
            parsed = parse_to_ir(parse_schema(yaml.safe_dump(raw)))
            connector.publish_schema(parsed, "main.result", "overwrite")
        assert connector.execute_sql("SHOW TABLES").fetchall() == []


@pytest.mark.parametrize("compact", [False, True])
def test_single_key_plan(compact, spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    opts = (dict(table_from=["a", "id"], table_to=["b", "id"]) if compact
            else dict(on_from="id", on_to="id"))
    raw = pipeline(**opts)
    parsed = parse_to_ir(raw)
    assert compile_select(parsed) == (
        "WITH `a` AS (\n  SELECT * FROM `aa`\n),\n`b` AS (\n  SELECT * FROM `bb`\n)"
        "\nSELECT *\nFROM `a`\n  LEFT JOIN `b` USING (`id`)"
    )
    assert compile_join_checks(parsed) == []
    a, b = spark.range(2), spark.range(3)
    engine = _make_engine(SparkBackend(spark=spark, is_local=True))
    df = engine.process_schema(raw, dataframes_in={"aa": a, "bb": b})
    assert df._jdf.logicalPlan().toString() == a.join(b, ["id"], "left")._jdf.logicalPlan().toString()


def test_checked_spark_join(spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    raw = pipeline(keys=KEYS, cardinality="one_to_one", check="required")
    engine = _make_engine(SparkBackend(spark=spark, is_local=True))
    df = spark.createDataFrame([(1, "X"), (1, "Y"), (1, None), (1, None), (None, "X"), (None, "X")], ["month", "entity"])
    assert engine.process_schema(raw, dataframes_in={"aa": df, "bb": df}).count() == 6
    with pytest.raises(ValueError, match="^Join a -> b: right side has 2 duplicate keys$"):
        engine.process_schema(raw, dataframes_in={"aa": df, "bb": df.union(df)})


def test_checked_duckdb_publication():
    from skifer_duckdb import DuckDBConnector

    parsed = parse_to_ir(pipeline(keys=KEYS, cardinality="one_to_one", check="required"))
    with DuckDBConnector() as c:
        for name in ("aa", "bb"):
            c.execute_sql(f"CREATE TABLE {name} AS SELECT * FROM (VALUES (1,'X'),(1,'Y')) t(month,entity)")
        assert sorted(c.execute_schema(parsed).dataframe.fetchall()) == [(1, "X"), (1, "Y")]
        for name in ("aa", "bb"):
            c.execute_sql(f"INSERT INTO {name} VALUES (1,NULL),(1,NULL),(NULL,'X'),(NULL,'X')")
        assert len(c.execute_schema(parsed).dataframe.fetchall()) == 6
        c.execute_sql("INSERT INTO aa SELECT * FROM aa")
        with pytest.raises(ValueError, match="^Join a -> b: left side has 2 duplicate keys$"):
            c.publish_schema(parsed, "main.result", "overwrite")
        assert c.execute_sql("SHOW TABLES").fetchall() == [("aa",), ("bb",)]


def test_checked_stream_refused_at_load():
    raw = pipeline(keys=KEYS, cardinality="many_to_one", check="required")
    raw["tables"][0]["streaming"] = True
    raw["materialization"] = "streaming_table"
    with pytest.raises(ValueError, match="required cardinality checks need bounded"):
        parse_schema(yaml.safe_dump(raw))


def test_duplicate_prevents_certified_stage(tmp_path):
    from contextlib import closing
    from uuid import uuid4
    from skifer_duckdb import DuckDBConnector
    from skifer_duckdb.certified_publication import DuckDBCertifiedPublisher
    from skifer.observability.certified_publisher import publish_certified

    raw = pipeline(keys=KEYS, cardinality="many_to_one", check="required")
    raw["data_product"] = {"id": "test-product", "version": "1.0.0"}
    raw["contract"] = {"output": {"month": {"logical_type": "integer"}}}
    parsed = parse_to_ir(raw)
    with DuckDBConnector(path=str(tmp_path / "test.db")) as c:
        for name in ("aa", "bb"):
            c.execute_sql(f"CREATE TABLE {name} AS SELECT 1 AS month, 'X' AS entity")
        c.execute_sql("INSERT INTO bb SELECT * FROM bb")
        with closing(DuckDBCertifiedPublisher(c)) as publisher:
            inventory = "SELECT schema_name FROM information_schema.schemata ORDER BY 1"
            before = c.execute_sql(inventory).fetchall()
            with pytest.raises(ValueError, match="^Join a -> b: right side has 1 duplicate keys$"):
                publish_certified(parsed, publisher=publisher, store=publisher.store, monitor=c,
                                  target_fqn="main.result", run_id=str(uuid4()))
            assert c.execute_sql(inventory).fetchall() == before
            assert c.execute_sql("SHOW TABLES").fetchall() == [("aa",), ("bb",)]


def test_checked_materialized_view_refuses_before_output_ddl():
    from unittest.mock import Mock
    from tests.test_materialized_view import _make_engine

    backend = Mock()
    engine = _make_engine(backend, params={"sql_warehouse_id": "test-warehouse"})
    raw = pipeline(keys=KEYS, cardinality="many_to_one", check="required")
    raw["materialization"] = {"type": "materialized_view"}
    backend.execute_sql_on_warehouse.return_value = [["2"]]
    with pytest.raises(ValueError, match="right side has 2 duplicate keys"):
        engine._create_materialized_view(raw, "output", "result")
    assert backend.execute_sql_on_warehouse.call_count == 1
    backend.ensure_schema_exists.assert_not_called()
    backend.create_materialized_view.assert_not_called()
    backend.refresh_materialized_view.assert_not_called()
    backend.write_table.assert_not_called()
