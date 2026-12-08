"""Contract checks with recording DB-API cursors, without a warehouse."""

import subprocess
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from skifer.core.connector import (
    WRITE_MODES, CatalogContract, ColumnInfo, ExecutionContract, PublicationContract, RowsContract,
)
from skifer.databricks.warehouse import DatabricksWarehouseConnector


class Cursor:
    def __init__(self):
        self.description = [("id",)]
        self.execute = Mock()
        self.close = Mock()
        self.fetchmany = Mock()
        self.fetchone = Mock()
        self.fetchall = Mock()


@pytest.fixture
def warehouse():
    cursor = Cursor()
    connection = Mock()
    connection.cursor.return_value = cursor
    yield DatabricksWarehouseConnector(connection, catalog="main", schema="gold"), cursor
    connection.close.assert_not_called()
    connection.commit.assert_not_called()
    connection.rollback.assert_not_called()


def test_warehouse_module_imports_without_driver():
    subprocess.run([sys.executable, "-c", "import sys, skifer.databricks.warehouse\n"
                    "assert 'databricks.sql' not in sys.modules"], check=True)


@pytest.mark.parametrize("query_id", ["server-operation-guid", None, "absent"])
def test_server_statement_id_and_bounded_native_rows(warehouse, query_id):
    connector, cursor = warehouse
    if query_id != "absent":
        cursor.query_id = query_id
    values = (None, True, 12, 1.5, "ok", b"x", Decimal("1.20"), date(2026, 1, 1),
              datetime(2026, 1, 1, 3), [1], {"code": 2})
    names = [f"field{i}" for i in range(len(values))]
    cursor.description = [(name,) for name in names]
    cursor.fetchmany.return_value = [values]
    result = connector.execute_sql_with_metadata("SELECT * FROM orders")
    assert result.statement_id == (None if query_id == "absent" else query_id)
    assert result.dataframe is cursor
    cursor.close.assert_not_called()
    assert connector.fetch_rows(result.dataframe, 1) == [dict(zip(names, values))]
    cursor.fetchmany.assert_called_once_with(1)
    cursor.close.assert_called_once_with()


def test_caller_can_release_unread_result(warehouse):
    connector, cursor = warehouse
    result = connector.execute_sql_with_metadata("SELECT 1")
    assert result.dataframe is cursor
    cursor.close.assert_not_called()
    result.dataframe.close()
    cursor.close.assert_called_once_with()
    cursor.fetchmany.assert_not_called()


def test_driver_row_recursive_conversion(warehouse):
    connector, cursor = warehouse
    row = Mock()
    row.asDict.return_value = {"id": [{"nested": 2}]}
    cursor.fetchmany.return_value = [row]
    assert connector.fetch_rows(cursor, 1) == [{"id": [{"nested": 2}]}]
    row.asDict.assert_called_once_with(recursive=True)


@pytest.mark.parametrize("limit, names", [(-1, ["id"]), (1, ["id", "id"]), (0, ["id"])])
def test_limits_before_read(warehouse, limit, names):
    connector, cursor = warehouse
    cursor.description = [(name,) for name in names]
    if limit == 0:
        assert connector.fetch_rows(cursor, limit) == []
    else:
        with pytest.raises(ValueError):
            connector.fetch_rows(cursor, limit)
    cursor.fetchmany.assert_not_called()
    cursor.close.assert_called_once_with()


def test_no_row_statement_releases_cursor(warehouse):
    connector, cursor = warehouse
    cursor.description = None
    cursor.query_id = "server-ddl"
    result = connector.execute_sql_with_metadata("SET TIME ZONE 'UTC'")
    assert result.dataframe is None
    assert result.statement_id == "server-ddl"
    cursor.close.assert_called_once_with()


@pytest.mark.parametrize("method", ["execute", "fetchmany", "view", "columns", "table_exists"])
def test_cursor_released_on_error(warehouse, method):
    connector, cursor = warehouse
    if method == "fetchmany":
        cursor.fetchmany.side_effect = RuntimeError("fetch failed")
    else:
        cursor.execute.side_effect = RuntimeError("execute failed")
    with pytest.raises(RuntimeError):
        if method == "execute":
            connector.execute_sql_with_metadata("SELECT 1")
        elif method == "fetchmany":
            connector.fetch_rows(cursor, 1)
        elif method == "view":
            connector.create_or_replace_view("v", "SELECT 1")
        else:
            getattr(connector, method)("orders")
    cursor.close.assert_called_once_with()


@pytest.mark.parametrize("name, resolved", [("v", "main.gold.v"), ("s.v", "main.s.v"),
                                            ("a-b.s.v c", "a-b.s.v c")])
def test_literal_resolution_and_view_ddl(warehouse, name, resolved):
    connector, cursor = warehouse
    assert connector.resolve_fqn(name) == resolved
    connector.create_or_replace_view(name, "SELECT 1")
    quoted = ".".join(f"`{part}`" for part in resolved.split("."))
    cursor.execute.assert_called_once_with(f"CREATE OR REPLACE VIEW {quoted} AS\nSELECT 1")
    cursor.close.assert_called_once_with()


@pytest.mark.parametrize("name", ["", "a..v", "a.b.c.v", "a. ", "'a'", '"a"', "`a`", "[a]"])
def test_invalid_literal_before_ddl(warehouse, name):
    connector, cursor = warehouse
    with pytest.raises(ValueError):
        connector.create_or_replace_view(name, "SELECT 1")
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("sql", ["DELETE FROM x", "SELECT 1; SELECT 2"])
def test_view_requires_one_query(warehouse, sql):
    connector, cursor = warehouse
    with pytest.raises(ValueError):
        connector.create_or_replace_view("v", sql)
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("name, sql", [
    ("v", "SELECT 1; DROP TABLE x"),
    ("v", "SELECT 1 -- x\n; DROP TABLE x"),
    ("v", "DROP TABLE x"),
    ("v", "SELECT 1 /* */; DELETE FROM t"),
    ("main.gold.v`x", "SELECT 1"),
    ("main.gold.v;x", "SELECT 1"),
    ("main.gold.v.x", "SELECT 1"),
])
def test_unsafe_view_refused_before_execute(warehouse, name, sql):
    connector, cursor = warehouse
    with pytest.raises(ValueError):
        connector.create_or_replace_view(name, sql)
    cursor.execute.assert_not_called()


def test_catalog_inspection(warehouse):
    connector, cursor = warehouse
    cursor.fetchone.return_value = (1,)
    assert connector.table_exists("ANALYTICS.sales.Orders")
    sql, params = cursor.execute.call_args.args
    assert "`ANALYTICS`.information_schema.tables" in sql and params == ["sales", "Orders"]
    cursor.fetchone.return_value = None
    assert not connector.table_exists("missing")
    cursor.fetchall.return_value = [("value", "DECIMAL(8,2)", "YES"), ("id", "INT", "NO")]
    assert connector.columns("orders") == [
        ColumnInfo("value", "DECIMAL(8,2)", True), ColumnInfo("id", "INT", False),
    ]
    sql, params = cursor.execute.call_args.args
    assert "`main`.information_schema.columns" in sql and "ORDER BY ordinal_position" in sql
    assert params == ["gold", "orders"]
    cursor.fetchall.return_value = []
    with pytest.raises(LookupError):
        connector.columns("missing")
    assert cursor.close.call_count == 4


@pytest.mark.parametrize("mode", [*WRITE_MODES, "merge"])
def test_unqualified_write_and_preflight_have_no_effect(warehouse, mode):
    from skifer.core.ir import parse_to_ir
    from skifer.core.pipeline import preflight
    from skifer.core.schema_loader import parse_schema

    connector, cursor = warehouse
    assert all(isinstance(connector, protocol) for protocol in
               (ExecutionContract, RowsContract, CatalogContract, PublicationContract))
    assert connector.capabilities.contract_version == 1
    assert connector.capabilities.dialect == "databricks"
    assert connector.capabilities.writes == frozenset()
    assert not connector.guarantees_table_format("orders", mode, "delta")
    with pytest.raises(ValueError, match=f"{mode!r} is not qualified.*warehouse"):
        connector.write_table("orders", "SELECT 1", mode)
    schema = parse_schema("tables: [{name: orders, alias: ord}]\nselect_final: [[id, id]]")
    report = preflight(parse_to_ir(schema), connector, action="publish", mode=mode)
    assert not report.ok and report.sql is None
    assert report.blocking == (f"Connector does not support write mode {mode!r}; supported modes: [].",)
    connector.connection.cursor.assert_not_called()
    cursor.execute.assert_not_called()


def _semantic_roundtrip():
    from skifer.semantic.resolver import SemanticQuery
    from skifer.semantic.semantic import SemanticEngine

    root = Path(__file__).resolve().parents[1]
    connection = Mock()
    read, ddl = Cursor(), Cursor()
    connection.cursor.side_effect = [read, ddl]
    connector = DatabricksWarehouseConnector(connection, catalog="main", schema="default")
    engine = SemanticEngine.from_backend(
        connector, models_dir=str(root / "examples/14_domain_graph/semantic_models")
    )
    query = SemanticQuery("orders", metrics=["revenue"], group_by=["customers.segment"],
                          filters=[{"column": "status", "operator": "eq", "value": "DONE"}],
                          date_from="2026-01-01")
    assert engine.dialect == "databricks"
    result = engine.query(query)
    connector.fetch_rows(result, 0)
    sql, = read.execute.call_args.args
    assert sql.encode("utf-8") == (root / "tests/parity/goldens/databricks/semantic_query.sql").read_bytes()
    with patch.object(connector, "create_or_replace_view", wraps=connector.create_or_replace_view) as publish:
        name = engine.create_view(query, view_name="v_revenue")
        publish.assert_called_once_with(name, sql)
    quoted = ".".join(f"`{part}`" for part in connector.resolve_fqn(name).split("."))
    ddl.execute.assert_called_once_with(f"CREATE OR REPLACE VIEW {quoted} AS\n{sql}")
    read.close.assert_called_once_with()
    ddl.close.assert_called_once_with()
    connection.close.assert_not_called()
    assert "pyspark" not in sys.modules


def test_warehouse_semantic_query_and_view_without_engine():
    subprocess.run([sys.executable, "-c", "import runpy, sys\n"
                    "runpy.run_path(sys.argv[1])['_semantic_roundtrip']()", __file__], check=True)
