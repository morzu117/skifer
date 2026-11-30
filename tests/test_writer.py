import logging
from uuid import uuid4

import pytest

from skifer.core.writer import _quote_namespace, write_dataframe


@pytest.mark.parametrize(
    ("namespace", "expected"),
    [
        ("silver_jdoe", "`silver_jdoe`"),
        (" default . silver_jdoe ", "`default`.`silver_jdoe`"),
        ("`default`.`silver_jdoe`", "`default`.`silver_jdoe`"),
    ],
)
def test_quote_namespace_quotes_each_part(namespace, expected):
    assert _quote_namespace(namespace) == expected


def test_quote_namespace_rejects_empty_namespace():
    with pytest.raises(ValueError, match="Schema name cannot be empty"):
        _quote_namespace("   ")


def test_empty_dataframe_keeps_existing_table_and_logs_warning(spark, caplog):
    schema = f"writer_{uuid4().hex}"
    table = "empty_result_target"
    fqn = f"`{schema}`.`{table}`"
    spark.sql(f"CREATE DATABASE `{schema}`")
    try:
        spark.createDataFrame([(1, "kept")], ["id", "value"]).write.format(
            "delta"
        ).mode("overwrite").saveAsTable(f"{schema}.{table}")
        empty = spark.createDataFrame([], "id long, value string")

        with caplog.at_level(logging.WARNING, logger="skifer.core.writer"):
            write_dataframe(empty, fqn, table, is_local=True, spark=spark)

        assert [tuple(row) for row in spark.table(f"{schema}.{table}").collect()] == [
            (1, "kept")
        ]
        assert (
            f"     -> [Write] WARNING: Dataframe for {table} is empty. Skipping write."
            in caplog.messages
        )
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS `{schema}` CASCADE")
