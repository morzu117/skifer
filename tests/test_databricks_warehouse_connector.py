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
from skifer.testing.connector_conformance import ConnectorConformance

pytest_plugins = ("tests.warehouse_live",)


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


def test_warehouse_engine_version(warehouse):
    connector, cursor = warehouse
    cursor.fetchone.return_value = ("2026.50",)
    assert connector.engine_version() == "2026.50"
    cursor.execute.assert_called_once_with("SELECT current_version().dbsql_version")
    cursor.close.assert_called_once_with()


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


def _candidate_sql(mode, target, select):
    prefix = {"view": "CREATE OR REPLACE VIEW", "overwrite": "CREATE OR REPLACE TABLE",
              "append": "INSERT INTO"}[mode]
    clause = {"view": "AS", "overwrite": "USING DELTA AS", "append": "BY NAME"}[mode]
    return f"{prefix} {target} {clause} {select}"


@pytest.mark.live("databricks_warehouse")
@pytest.mark.parametrize("mode", ["view", "append", "overwrite"])
@pytest.mark.parametrize("measurement", ["statement_id", "preservation", "transaction"])
def test_warehouse_publication_measurement(warehouse_session, mode, measurement):
    from databricks.sql.exc import ServerOperationError

    session = warehouse_session
    target = session.name(f"{mode}_{measurement}")
    initial_mode = "view" if mode == "view" else "overwrite"
    session.execute(_candidate_sql(initial_mode, target, "SELECT 1 AS id"))

    def snapshot():
        statement_id, rows = session.execute(f"SELECT * FROM {target} ORDER BY id")
        assert statement_id
        return rows, session.connector.columns(target)

    before = snapshot()
    statement = _candidate_sql(mode, target, "SELECT 2 AS id")
    if measurement == "statement_id":
        statement_id, _ = session.execute(statement)
        assert statement_id
        assert [row[0] for row in snapshot()[0]] == ([1, 2] if mode == "append" else [2])
        print(f"{mode} statement_id={statement_id}")
        if mode != "view":
            _, detail = session.execute(f"DESCRIBE DETAIL {target}")
            assert detail[0].format == "delta"
            print(f"{mode} format=delta")
    elif measurement == "preservation":
        # Views analyze their definition at DDL time. Table writes evaluate the rows.
        invalid = ("SELECT missing_column AS id" if mode == "view" else
                   "SELECT CAST(raise_error('qualification') AS INT) AS id FROM range(2)")
        with pytest.raises(ServerOperationError) as error:
            session.execute(_candidate_sql(mode, target, invalid))
        assert ("UNRESOLVED_COLUMN" if mode == "view" else "qualification") in str(error.value)
        assert snapshot() == before
        print(f"{mode} rows_and_schema_preserved=True")
    else:
        with pytest.raises(ServerOperationError, match="PARSE_SYNTAX_ERROR"):
            session.execute("BEGIN")
        begin_id, _ = session.execute("BEGIN TRANSACTION")
        verdict = ("TRANSACTION_NOT_SUPPORTED.WRITE_NON_CATALOG_MANAGED_TABLE"
                   if mode == "append" else "TRANSACTION_NOT_SUPPORTED.COMMAND")
        try:
            if mode != "view":
                with pytest.raises(ValueError, match="is not qualified"):
                    session.connector.write_table(target, "SELECT 2 AS id", mode)
            with pytest.raises(ServerOperationError) as error:
                if mode == "view":
                    session.connector.create_or_replace_view(target, "SELECT 2 AS id")
                else:
                    session.execute(statement)
            assert f"[{verdict}]" in str(error.value)
        finally:
            rollback_id, _ = session.execute("ROLLBACK")
        assert snapshot() == before
        print(f"{mode} BEGIN=syntax_error BEGIN_TRANSACTION={begin_id} "
              f"write={verdict} ROLLBACK={rollback_id} target_restored=True")


@pytest.mark.live("databricks_warehouse")
def test_warehouse_semantic_query_and_view_live(warehouse_session, monkeypatch, tmp_path):
    from skifer.semantic.access_policy import ConsumerContext
    from skifer.semantic.semantic import SemanticEngine
    from skifer.semantic.resolver import SemanticQuery
    from tests import test_board_semantic_contract as board

    session = warehouse_session
    target = session.name("board")
    session.execute(
        f"CREATE TABLE {target} AS SELECT * FROM VALUES "
        "('A','North',12,true),('A','South',5,false),"
        "('B','North',100,true),('B','South',7,false) AS orders(tenant,region,amount,active)"
    )
    monkeypatch.setitem(board.MODEL, "table", target)
    engine = SemanticEngine.from_backend(session.connector, models_dir=board._models_dir(tmp_path))
    query = SemanticQuery("orders", metrics=["revenue"], group_by=["region"])
    for tenant, totals in [("A", [12, 5]), ("B", [100, 7])]:
        consumer = ConsumerContext(tenant, "dashboard", attributes={"tenant": tenant})
        result = engine.query_with_evidence(query, consumer_context=consumer)
        assert result.evidence.statement_id
        rows = session.connector.fetch_rows(result.dataframe, 3)
        assert sorted((r["region"], r["revenue"]) for r in rows) == list(zip(["North", "South"], totals))

    # Publish an ordinary view that retains the policy column for downstream consumers.
    view = session.name("board_view")
    session.connector.create_or_replace_view(view, f"SELECT tenant, region, amount FROM {target}")
    result = session.connector.execute_sql_with_metadata(f"SELECT * FROM {view} ORDER BY tenant, region")
    assert result.statement_id
    assert [(r["tenant"], r["region"], r["amount"]) for r in session.connector.fetch_rows(
        result.dataframe, 5
    )] == [("A", "North", 12), ("A", "South", 5), ("B", "North", 100), ("B", "South", 7)]


@pytest.mark.live("databricks_warehouse")
class TestWarehouseConformance(ConnectorConformance):
    # BEGIN TRANSACTION succeeds, but DDL fails with TRANSACTION_NOT_SUPPORTED.COMMAND
    # and INSERT on default Delta tables with TRANSACTION_NOT_SUPPORTED.WRITE_NON_CATALOG_MANAGED_TABLE.
    # Participation on catalogManaged tables remains unmeasured.
    supports_caller_transactions = False
    joins_caller_transaction = False

    @pytest.fixture(autouse=True)
    def borrowed_connection(self, warehouse_session, request):
        self.session = warehouse_session
        writes = self.session.connector.capabilities.writes
        inapplicable = {
            "test_write_table_overwrites_with_an_empty_result": "overwrite",
            "test_failed_overwrite_preserves_existing_table": "overwrite",
            "test_append_refuses_an_absent_table": "append",
            "test_append_refuses_a_view": "append",
            "test_append_refuses_additional_columns": "append",
            "test_append_refuses_missing_columns": "append",
            "test_append_type_check_matches_declaration": "append",
        }
        mode = inapplicable.get(request.node.name)
        if mode and mode not in writes:
            pytest.skip(f"Requires qualified {mode}")
        self.server_statement_id = None
        yield
        assert self.server_statement_id, "The conformance case did not use the warehouse"

    def _relation_name(self, role):
        return self.session.prefix + role

    def make_connector(self):
        # Even the inherited protocol and name-only cases must reach the service.
        base = self.session.connector
        connector = DatabricksWarehouseConnector(base.connection, catalog=base.catalog, schema=base.schema)
        result = connector.execute_sql_with_metadata("SELECT 1 AS connected")
        self.server_statement_id = result.statement_id
        assert self.server_statement_id
        assert connector.fetch_rows(result.dataframe, 1) == [{"connected": 1}]
        return connector

    def seed_table(self, connector, name, select_sql):
        self.session.execute(f"CREATE OR REPLACE TABLE {connector.resolve_fqn(name)} AS {select_sql}")
