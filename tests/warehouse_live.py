"""Borrow a SQL connection scoped to the explicitly supplied qualification namespace."""

import logging
import os
from contextlib import closing
from urllib.parse import urlparse
from uuid import uuid4

import pytest

from skifer.databricks.warehouse import DatabricksWarehouseConnector


class WarehouseSession:
    def __init__(self, connection, catalog, schema):
        self.connector = DatabricksWarehouseConnector(connection, catalog=catalog, schema=schema)
        self.prefix = "skifer_q_" + uuid4().hex[:12] + "_"

    def name(self, role):
        return self.connector.resolve_fqn(self.prefix + role)

    def execute(self, sql, parameters=None):
        with closing(self.connector.connection.cursor()) as cursor:
            cursor.execute(sql, parameters)
            assert cursor.query_id
            return cursor.query_id, cursor.fetchall() if cursor.description else []

    def objects(self):
        _, objects = self.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = current_schema() AND startswith(table_name, ?)",
            [self.prefix],
        )
        return objects

    def cleanup(self):
        for name, kind in sorted(self.objects(), key=lambda row: row[1] != "VIEW"):
            assert name.startswith(self.prefix) and name.isidentifier()
            relation = "VIEW" if kind == "VIEW" else "TABLE"
            self.execute(f"DROP {relation} {self.connector.resolve_fqn(name)}")
        assert not self.objects()


@pytest.fixture(scope="session")
def warehouse_session():
    keys = ("PROFILE", "WAREHOUSE_ID", "CATALOG", "SCHEMA")
    profile, warehouse, catalog, schema = settings = [
        os.getenv("SKIFER_DBX_" + key) for key in keys
    ]
    if not all(settings):
        pytest.skip("Set all four warehouse qualification variables")
    sql = pytest.importorskip("databricks.sql")
    sdk = pytest.importorskip("databricks.sdk.core")
    # Authentication diagnostics can include the workspace URL.
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        try:
            config = sdk.Config(profile=profile)
            connection = sql.connect(
                server_hostname=urlparse(config.host).hostname,
                http_path=f"/sql/1.0/warehouses/{warehouse}",
                credentials_provider=lambda: config.authenticate, catalog=catalog, schema=schema,
            )
        except Exception as exc:
            pytest.fail(f"Warehouse connection failed ({type(exc).__name__})", pytrace=False)
        with closing(connection):
            session = WarehouseSession(connection, catalog, schema)
            _, rows = session.execute("SELECT current_catalog(), current_schema()")
            assert tuple(rows[0]) == (catalog, schema)
            try:
                yield session
            finally:
                session.cleanup()
    finally:
        logging.disable(previous)
