"""The local DataFrame, local SQL session and remote warehouse share one corpus."""

from datetime import date

import pytest
import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.spark_backend import SparkBackend
from skifer.core.sql_compiler import compile_select
from tests.parity.dataset import TABLES
from tests.parity.harness import _rows
from tests.parity.test_three_way_parity import (
    CALC_CASES, CASES, DUPLICATE_NULLS, FILTER_FORM_CASES, INTEGER_SUM, ParityCase,
    _yaml, filter_forms,
)
from tests.test_sql_compiler import _make_engine

pytest_plugins = ("tests.warehouse_live",)


def _literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, (date, str)):
        return "'" + str(value).replace("'", "''") + "'"
    return str(value)


@pytest.fixture(scope="module")
def warehouse_corpus(warehouse_session):
    for name, (columns, rows) in TABLES.items():
        fields = ", ".join(column for column, _, _ in columns)
        projection = ", ".join(
            f"CAST({column} AS {dtype.simpleString()}) AS {column}" for column, dtype, _ in columns
        )
        values = ", ".join("(" + ", ".join(map(_literal, row)) + ")" for row in rows)
        warehouse_session.execute(
            f"CREATE TABLE {warehouse_session.name(name)} USING DELTA AS "
            f"SELECT {projection} FROM VALUES {values} AS fixture({fields})"
        )
    return warehouse_session


def _cases():
    yield from (*CASES, *CALC_CASES, DUPLICATE_NULLS, INTEGER_SUM)
    for column, op, compact, entry in FILTER_FORM_CASES:
        for index, form in enumerate(filter_forms(column, op, compact, entry)):
            yield ParityCase(f"{column}_{index}", _yaml(
                table={"name": "filter_values", "alias": "fv", "filter": form},
                select_final=[["id", "id"], [column, column]],
            ))


@pytest.mark.live("databricks_warehouse")
@pytest.mark.parametrize("case", list(_cases()), ids=lambda case: case.id)
def test_warehouse_three_way_parity(warehouse_corpus, parity_spark, case):
    schema = parse_schema(case.yaml)
    parsed = parse_to_ir(schema)
    df = _make_engine(SparkBackend(spark=parity_spark, is_local=True)).process_schema(schema)
    local = parity_spark.sql(compile_select(parsed))
    connector = warehouse_corpus.connector
    result = connector.execute_sql_with_metadata(compile_select(parsed, warehouse_corpus.name))
    assert result.statement_id
    with result.dataframe as cursor:
        fields = [(name, f"decimal({precision},{scale})" if dtype == "decimal" else dtype)
                  for name, dtype, _, _, precision, scale, _ in cursor.description]
        remote = cursor.fetchall()
    declaration = yaml.safe_load(case.yaml)
    if "select_final" in declaration:
        assert df.columns == [target for _, target, *_ in declaration["select_final"]]
    elif "aggregate" in declaration:
        agg = declaration["aggregate"]
        assert df.columns == [*agg["group_by"], *(target for _, target, _ in agg["measures"])]
    assert df.dtypes == local.dtypes == fields
    expected = _rows(df.collect(), df.columns, df.columns)
    assert expected
    assert _rows(local.collect(), local.columns, df.columns) == expected
    assert _rows(remote, [name for name, _ in fields], df.columns) == expected
