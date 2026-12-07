"""Spark/Delta implementation of the shared connector conformance suite."""

import logging
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.pipeline import PublicationRefused, publish
from skifer.core.schema_loader import parse_schema
from skifer.core.spark_backend import SparkBackend
from skifer.core.spark_connector import SparkConnector
from skifer.semantic.resolver import SemanticQuery
from skifer.semantic.semantic import SemanticEngine
from skifer.testing.connector_conformance import ConnectorConformance


class TestSparkConnectorConformance(ConnectorConformance):
    append_checks_types = SparkConnector.append_checks_types
    joins_caller_transaction = SparkConnector.joins_caller_transaction
    supports_caller_transactions = SparkConnector.supports_caller_transactions

    @pytest.fixture(autouse=True)
    def _use_spark(self, request, spark):
        logger_name = "SQLQueryContextLogger"
        logger_registry = logging.Logger.manager.loggerDict
        previous_logger = logger_registry.get(logger_name)
        plugin_manager = getattr(request.config, "pluginmanager", None)
        get_plugin = getattr(plugin_manager, "get_plugin", None)
        logging_plugin = (
            get_plugin("logging-plugin") if callable(get_plugin) else None
        )
        capture_handlers = tuple(
            handler
            for handler in (
                getattr(logging_plugin, "caplog_handler", None),
                getattr(logging_plugin, "report_handler", None),
            )
            if isinstance(handler, logging.Handler)
        )
        original_formatters = tuple(
            getattr(handler, "formatter", None) for handler in capture_handlers
        )
        self.spark = spark
        yield
        # Spark 4 creates a PySparkLogger while reporting an expected analysis
        # failure. Pytest later attaches its capture handlers to every retained
        # logger, and PySparkLogger reformats those shared handlers as JSON.
        # Restore the process registry so this suite does not alter later tests.
        current_logger = logger_registry.get(logger_name)
        if isinstance(current_logger, logging.Logger):
            for handler in capture_handlers:
                current_logger.removeHandler(handler)
        for handler, formatter in zip(
            capture_handlers, original_formatters, strict=True
        ):
            handler.setFormatter(formatter)
        if previous_logger is None:
            logger_registry.pop(logger_name, None)
        else:
            logger_registry[logger_name] = previous_logger

    def make_connector(self):
        return SparkConnector(SparkBackend(self.spark, is_local=True))


def test_resolve_fqn_uses_local_schema_or_configured_catalog():
    backend = MagicMock()
    local = SparkConnector(backend, schema="analytics")
    catalogued = SparkConnector(backend, schema="analytics", catalog="main")

    assert local.resolve_fqn("orders") == "analytics.orders"
    assert catalogued.resolve_fqn("orders") == "main.analytics.orders"


def test_select_validation_uses_an_unexecuted_subquery_analysis():
    backend = MagicMock()
    connector = SparkConnector(backend)

    connector._validate_select("SELECT 1 AS id")

    backend.sql.assert_called_once_with("SELECT * FROM (SELECT 1 AS id) LIMIT 0")
    backend.execute_sql.assert_not_called()


def test_select_validation_propagates_non_analysis_failures():
    backend = MagicMock()
    failure = RuntimeError("Spark session is unavailable")
    backend.sql.side_effect = failure
    connector = SparkConnector(backend)

    with pytest.raises(RuntimeError, match="Spark session is unavailable") as caught:
        connector._validate_select("SELECT 1 AS id")

    assert caught.value is failure


def test_fetch_rows_refuses_duplicate_columns_before_reading():
    result = MagicMock()
    result.columns = ["id", "id"]
    connector = SparkConnector(MagicMock())

    with pytest.raises(ValueError, match=r"Duplicate result columns: \['id'\]"):
        connector.fetch_rows(result, 1)

    result.limit.assert_not_called()


def test_overwrite_runtime_failure_preserves_existing_table(spark):
    backend = SparkBackend(spark, is_local=True)
    connector = SparkConnector(backend)
    table = f"spark_connector_runtime_failure_{uuid4().hex}"
    target = connector._quoted_fqn(table)
    original = [
        {"id": 1, "label": "first"},
        {"id": 2, "label": "second"},
    ]

    try:
        connector.write_table(
            table,
            "SELECT 1 AS id, 'first' AS label "
            "UNION ALL SELECT 2, 'second'",
            "overwrite",
        )

        with pytest.raises(Exception, match="spark-connector-runtime-failure"):
            connector.write_table(
                table,
                "SELECT CAST(id AS INT) AS id, "
                "CAST(raise_error(concat('spark-connector-runtime-failure-', id)) "
                "AS STRING) AS label FROM range(2)",
                "overwrite",
            )

        rows = connector.fetch_rows(
            backend.sql(f"SELECT id, label FROM {target} ORDER BY id"), 10
        )
        assert rows == original
    finally:
        backend.drop_table(target)


def test_spark_append_refuses_existing_non_delta_table(spark):
    backend = SparkBackend(spark, is_local=True)
    connector = SparkConnector(backend)
    source = f"spark_connector_delta_source_{uuid4().hex}"
    table = f"spark_connector_parquet_target_{uuid4().hex}"
    source_target = connector._quoted_fqn(source)
    target = connector._quoted_fqn(table)
    schema = parse_to_ir(
        parse_schema(
            f"""
tables:
  - name: {source}
    alias: src
select_final:
  - [id, id]
sink:
  type: delta
"""
        )
    )

    try:
        connector.write_table(source, "SELECT 2 AS id", "overwrite")
        backend.sql("SELECT 1 AS id").write.format("parquet").saveAsTable(target)
        before = connector.fetch_rows(backend.sql(f"SELECT id FROM {target}"), 10)
        provider_before = next(
            row.data_type
            for row in backend.sql(f"DESCRIBE EXTENDED {target}").collect()
            if row.col_name == "Provider"
        )

        with pytest.raises(PublicationRefused) as caught:
            publish(schema, connector, table, "append")

        after = connector.fetch_rows(backend.sql(f"SELECT id FROM {target}"), 10)
        provider_after = next(
            row.data_type
            for row in backend.sql(f"DESCRIBE EXTENDED {target}").collect()
            if row.col_name == "Provider"
        )
        assert str(caught.value) == (
            "Sink format 'delta' is not guaranteed for this write"
        )
        assert after == before
        assert provider_after == provider_before == "parquet"
    finally:
        backend.drop_table(target)
        backend.drop_table(source_target)


def test_spark_delta_sink_append_and_overwrite_publish(spark):
    backend = SparkBackend(spark, is_local=True)
    connector = SparkConnector(backend)
    source = f"spark_connector_delta_source_{uuid4().hex}"
    table = f"spark_connector_delta_target_{uuid4().hex}"
    source_target = connector._quoted_fqn(source)
    target = connector._quoted_fqn(table)
    schema = parse_to_ir(
        parse_schema(
            f"""
tables:
  - name: {source}
    alias: src
select_final:
  - [id, id]
sink:
  type: delta
"""
        )
    )

    try:
        connector.write_table(source, "SELECT 2 AS id", "overwrite")
        connector.write_table(table, "SELECT 1 AS id", "overwrite")

        publish(schema, connector, table, "append")

        assert connector.fetch_rows(
            backend.sql(f"SELECT id FROM {target} ORDER BY id"), 10
        ) == [{"id": 1}, {"id": 2}]
        assert backend.sql(f"DESCRIBE DETAIL {target}").select("format").first()[0] == (
            "delta"
        )

        connector.write_table(source, "SELECT 3 AS id", "overwrite")
        publish(schema, connector, table, "overwrite")

        assert connector.fetch_rows(backend.sql(f"SELECT id FROM {target}"), 10) == [
            {"id": 3}
        ]
        assert backend.sql(f"DESCRIBE DETAIL {target}").select("format").first()[0] == (
            "delta"
        )
    finally:
        backend.drop_table(target)
        backend.drop_table(source_target)


def test_semantic_engine_queries_through_spark_connector(tmp_path, spark):
    backend = SparkBackend(spark, is_local=True)
    connector = SparkConnector(backend)
    table = f"spark_connector_semantic_{uuid4().hex}"
    connector.write_table(
        table,
        "SELECT 'North' AS region, 12 AS amount "
        "UNION ALL SELECT 'South', 5",
        "overwrite",
    )
    models_dir = tmp_path / "semantic_models"
    models_dir.mkdir()
    model = {
        "key": "orders",
        "name": "orders",
        "table": connector.resolve_fqn(table),
        "dimensions": [{"name": "region", "sql": "region", "type": "string"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }
    (models_dir / "orders.yaml").write_text(
        yaml.safe_dump({"models": [model]}), encoding="utf-8"
    )
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump(
            {
                "models": [
                    {
                        "key": "orders",
                        "file": "orders.yaml",
                        "dimensions": ["region"],
                        "metrics": ["revenue"],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    try:
        semantic = SemanticEngine.from_backend(
            connector, models_dir=str(models_dir), dialect="databricks"
        )
        result = semantic.query(
            SemanticQuery("orders", metrics=["revenue"], group_by=["region"])
        )

        assert sorted(connector.fetch_rows(result, 10), key=lambda row: row["region"]) == [
            {"region": "North", "revenue": 12},
            {"region": "South", "revenue": 5},
        ]
    finally:
        backend.drop_table(connector._quoted_fqn(table))
