"""Compare executed values (not SQL types) across DataFrame, Spark SQL and DuckDB."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from itertools import zip_longest

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import compile_select


@dataclass(frozen=True)
class Outcome:
    columns: tuple[str, ...]
    rows_dataframe: list[tuple]
    rows_spark_sql: list[tuple]
    rows_duckdb: list[tuple]
    sql_spark: str
    sql_duckdb: str


def _normalize(value):
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return Decimal(str(value)).quantize(Decimal("1e-9"))
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, str):
        return value
    raise AssertionError(f"Unsupported parity value type: {type(value).__name__}")


def _rows(rows, columns, ordered):
    indices = [columns.index(column) for column in ordered]
    normalized = [tuple(_normalize(row[i]) for i in indices) for row in rows]
    return sorted(normalized, key=lambda row: tuple((v is None, str(v)) for v in row))


def run_three_way(spark, duck, yaml_text) -> Outcome:
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    schema = parse_schema(yaml_text)
    parsed = parse_to_ir(schema)
    sql_spark = compile_select(parsed)
    sql_duckdb = compile_select(parsed, dialect="duckdb")
    sqls = f"Spark SQL:\n{sql_spark}\nDuckDB SQL:\n{sql_duckdb}"
    dataframe = _make_engine(SparkBackend(spark=spark, is_local=True)).process_schema(schema)
    spark_sql = spark.sql(sql_spark)
    duck_result = duck.execute(sql_duckdb)
    duck_columns = [column[0] for column in duck_result.description]
    columns = tuple(sorted(dataframe.columns))
    for route, actual in (("Spark SQL", spark_sql.columns), ("DuckDB SQL", duck_columns)):
        assert sorted(actual) == list(columns), (
            f"{route} columns differ from Spark DataFrame: {actual!r} != {columns!r}\n{sqls}"
        )
    _assert_declared_schema(yaml_text, dataframe, spark_sql, duck_result.description)
    return Outcome(
        columns,
        _rows(dataframe.collect(), dataframe.columns, columns),
        _rows(spark_sql.collect(), spark_sql.columns, columns),
        _rows(duck_result.fetchall(), duck_columns, columns),
        sql_spark,
        sql_duckdb,
    )


def assert_three_way(spark, duck, yaml_text):
    outcome = run_three_way(spark, duck, yaml_text)
    assert outcome.rows_dataframe, "an empty result proves nothing"
    for route, rows in (("Spark SQL", outcome.rows_spark_sql), ("DuckDB SQL", outcome.rows_duckdb)):
        if rows == outcome.rows_dataframe:
            continue
        differences = [
            (expected, actual)
            for expected, actual in zip_longest(outcome.rows_dataframe, rows)
            if expected != actual
        ]
        assert not differences, (
            f"{route} differs from Spark DataFrame; columns={outcome.columns!r}\n"
            f"First differing rows (DataFrame, {route}): {differences[:5]!r}\n"
            f"Spark SQL:\n{outcome.sql_spark}\nDuckDB SQL:\n{outcome.sql_duckdb}"
        )
    return outcome


# Spark DataFrame, Spark SQL, DuckDB (native schema names in route order).
_PROMISED_TYPES = {
    "cast:string": ("string", "string", "VARCHAR"),
    "cast:double": ("double", "double", "DOUBLE"),
    "count": ("bigint", "bigint", "BIGINT"),
    "count_distinct": ("bigint", "bigint", "BIGINT"),
    # See test_integer_sum_type_diverges in test_divergences.py.
    "integer_sum": ("bigint", "bigint", "HUGEINT"),
}


def _assert_declared_schema(yaml_text, dataframe, spark_sql, duck_description):
    import yaml
    from tests.parity.dataset import TABLES

    declaration = yaml.safe_load(yaml_text)
    expected_types = {}
    if "select_final" in declaration:
        projection = declaration["select_final"]
        columns = [target for _, target, *_ in projection]
        for _, target, *operations in projection:
            if operations and operations[0] and isinstance(operations[0][-1], str):
                final_op = operations[0][-1]
                if final_op.startswith("cast:"):
                    expected_types[target] = _PROMISED_TYPES[final_op]
    elif "aggregate" in declaration:
        aggregate = declaration["aggregate"]
        columns = list(aggregate["group_by"])
        integer_inputs = {
            name for table in declaration["tables"]
            for name, _, sql_type in TABLES[table["name"]][0] if sql_type == "INTEGER"
        }
        for source, target, function in aggregate["measures"]:
            columns.append(target)
            if function in ("count", "count_distinct"):
                expected_types[target] = _PROMISED_TYPES[function]
            elif function == "sum" and source in integer_inputs:
                expected_types[target] = _PROMISED_TYPES["integer_sum"]
    else:
        return

    routes = (dataframe.dtypes, spark_sql.dtypes,
              [(name, str(dtype)) for name, dtype, *_ in duck_description])
    for index, (route, fields) in enumerate(zip(("Spark DataFrame", "Spark SQL", "DuckDB"), routes)):
        present = [name for name, _ in fields]
        for column in expected_types:
            assert column in present, f"{route} missing column {column!r}; present columns: {present!r}"
        assert [name for name, _ in fields] == columns, route
        types = dict(fields)
        for column, expected in expected_types.items():
            assert types[column] == expected[index], (route, column)
