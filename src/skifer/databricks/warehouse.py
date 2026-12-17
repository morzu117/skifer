"""Databricks SQL warehouse transport over a caller-owned DB-API connection."""

from contextlib import closing
from typing import Any

from skifer.core.connector import ColumnInfo, ConnectorCapabilities, ExecutionResult, WriteMode


def _parts(name: str) -> list[str]:
    parts = name.split(".") if isinstance(name, str) else []
    if (not 1 <= len(parts) <= 3 or not all(part.strip() for part in parts)
            or any(char in name for char in """'`"[]""")):
        raise ValueError(f"Expected one to three literal, unquoted name parts: {name!r}")
    return parts


class DatabricksWarehouseConnector:
    (
    """Contract v1. Live warehouse qualification is pending for this transport."""
        "\n\nFor statements returning rows, the caller owns the live cursor in "
        "result.dataframe and its server handle. Release it with "
        "connector.fetch_rows(result.dataframe, limit) or result.dataframe.close()."
    )

    capabilities = ConnectorCapabilities("databricks", frozenset())

    def __init__(self, connection, *, catalog: str, schema: str):
        if len(_parts(catalog)) != 1 or len(_parts(schema)) != 1:
            raise ValueError("catalog and schema must each be one unquoted identifier")
        self.connection = connection
        self.catalog = catalog
        self.schema = schema

    def engine_version(self) -> str:
        with closing(self.connection.cursor()) as cursor:
            cursor.execute("SELECT current_version().dbsql_version")
            return cursor.fetchone()[0]

    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult:
        cursor = self.connection.cursor()
        try:
            cursor.execute(sql)
            # Cursor.query_id is the driver's server operation GUID, cleared on close.
            statement_id = getattr(cursor, "query_id", None)
            has_rows = cursor.description is not None
            result = ExecutionResult(cursor if has_rows else None, statement_id,
                                     {"dialect": self.capabilities.dialect})
        except BaseException:
            cursor.close()
            raise
        if not has_rows:
            cursor.close()
        return result

    def fetch_rows(self, result, limit: int) -> list[dict[str, Any]]:
        with closing(result):
            if limit < 0:
                raise ValueError("limit must be non-negative")
            names = [column[0] for column in result.description]
            if len(names) != len(set(names)):
                raise ValueError("Duplicate result columns: use unique aliases")
            if not limit:
                return []
            return [
                row.asDict(recursive=True) if hasattr(row, "asDict")
                else dict(zip(names, row, strict=True))
                for row in result.fetchmany(limit)
            ]

    def resolve_fqn(self, name: str) -> str:
        parts = _parts(name)
        return ".".join([self.catalog, self.schema][:3 - len(parts)] + parts)

    def table_exists(self, fqn: str) -> bool:
        catalog, schema, table = self.resolve_fqn(fqn).split(".")
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(
                f"SELECT 1 FROM `{catalog}`.information_schema.tables "
                "WHERE table_schema = lower(?) AND table_name = lower(?) LIMIT 1",
                [schema, table],
            )
            return cursor.fetchone() is not None

    def columns(self, fqn: str) -> list[ColumnInfo]:
        catalog, schema, table = self.resolve_fqn(fqn).split(".")
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(
                f"SELECT column_name, full_data_type, is_nullable FROM `{catalog}`.information_schema.columns "
                "WHERE table_schema = lower(?) AND table_name = lower(?) ORDER BY ordinal_position",
                [schema, table],
            )
            columns = [ColumnInfo(name, dtype, nullable == "YES" if nullable else None)
                       for name, dtype, nullable in cursor.fetchall()]
        if not columns:
            raise LookupError(f"Relation {self.resolve_fqn(fqn)!r} does not exist")
        return columns

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None:
        from sqlglot import exp, parse
        from sqlglot.errors import ParseError

        target = ".".join(f"`{part}`" for part in self.resolve_fqn(fqn).split("."))
        if ";" in target:
            raise ValueError("A view name cannot contain a semicolon")
        try:
            statements = parse(select_sql, read="databricks")
        except ParseError as exc:
            raise ValueError("Provide exactly one valid SELECT statement") from exc
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError("Provide exactly one SELECT statement")
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(f"CREATE OR REPLACE VIEW {target} AS\n{select_sql}")

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None:
        raise ValueError(f"Write mode {mode!r} is not qualified on the Databricks SQL warehouse surface")

    def guarantees_table_format(self, fqn: str, mode: WriteMode, table_format: str) -> bool:
        return False
