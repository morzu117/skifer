"""DuckDB reference implementation for the shared connector conformance suite."""

from contextlib import contextmanager, suppress

import duckdb

from skifer.core.connector import ColumnInfo, ConnectorCapabilities, ExecutionResult, WriteMode


def _parts(name: str) -> list[str]:
    if not isinstance(name, str) or any(char in name for char in "`\"'[]"):
        raise ValueError(f"Expected an unquoted relation name: {name!r}")
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or any(not part.strip() for part in parts):
        raise ValueError(f"Expected one to three non-empty name parts: {name!r}")
    return parts


def _quote_fqn(name: str) -> str:
    return ".".join('"' + part + '"' for part in _parts(name))


_DML_STATEMENT_TYPES = {"DELETE", "INSERT", "MERGE_INTO", "UPDATE"}
_NO_RESULT_STATEMENT_TYPES = {
    "ALTER",
    "ANALYZE",
    "ATTACH",
    "CREATE",
    "CREATE_FUNC",
    "DETACH",
    "DROP",
    "LOAD",
    "PREPARE",
    "SET",
    "TRANSACTION",
    "VACUUM",
    "VARIABLE_SET",
}


def _has_returning_clause(sql: str) -> bool:
    """Find a top-level DML RETURNING clause without matching strings or comments."""
    tokens = duckdb.tokenize(sql)
    depth = 0
    found_dml = False
    for index, (start, token_type) in enumerate(tokens):
        end = tokens[index + 1][0] if index + 1 < len(tokens) else len(sql)
        token = sql[start:end].strip()
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif token_type == duckdb.token_type.keyword and depth == 0:
            keyword = token.upper()
            if keyword in _DML_STATEMENT_TYPES:
                found_dml = True
            elif found_dml and keyword == "RETURNING":
                return True
    return False


def _has_no_result(statement) -> bool:
    statement_type = statement.type.name
    if statement_type in _DML_STATEMENT_TYPES:
        return not _has_returning_clause(statement.query)
    return statement_type in _NO_RESULT_STATEMENT_TYPES


class DuckDBConnector:
    """Small reference connector used only by the core repository's tests."""

    capabilities = ConnectorCapabilities("duckdb", {"overwrite", "append"})
    check_append_columns = True
    check_append_types = True

    def __init__(self, path=":memory:", *, connection=None, default_schema="main"):
        if connection is not None and not isinstance(connection, duckdb.DuckDBPyConnection):
            raise ValueError("connection must be a duckdb.DuckDBPyConnection")
        if len(_parts(default_schema)) != 1:
            raise ValueError("default_schema must be one unquoted identifier")
        self.default_schema = default_schema
        self._owns_connection = connection is None
        self.connection = connection if connection is not None else duckdb.connect(path)

    def engine_version(self) -> str:
        return duckdb.__version__

    def close(self):
        if self._owns_connection:
            self.connection.close()

    def _execute_command(self, sql: str) -> None:
        self.connection.execute(sql).fetchall()

    def _fetchone(self, sql: str, parameters=None):
        if parameters is None:
            result = self.connection.execute(sql)
        else:
            result = self.connection.execute(sql, parameters)
        row = result.fetchone()
        result.fetchall()
        return row

    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult:
        statements = self.connection.extract_statements(sql)
        if len(statements) == 1 and _has_no_result(statements[0]):
            self._execute_command(sql)
            return ExecutionResult(
                dataframe=None,
                statement_id=None,
                metadata={"dialect": "duckdb"},
            )
        return ExecutionResult(
            dataframe=self.connection.sql(sql),
            statement_id=None,
            metadata={"dialect": "duckdb"},
        )

    def fetch_rows(self, result, limit: int) -> list[dict]:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        columns = list(result.columns)
        duplicates = sorted({name for name in columns if columns.count(name) > 1})
        if duplicates:
            raise ValueError(f"Duplicate result columns: {duplicates}; use unique aliases")
        return [
            dict(zip(columns, row, strict=True))
            for row in result.limit(limit).fetchall()
        ]

    def resolve_fqn(self, name: str) -> str:
        parts = _parts(name)
        return f"{self.default_schema}.{name}" if len(parts) == 1 else name

    def _catalog_parts(self, name: str) -> list[str]:
        parts = _parts(self.resolve_fqn(name))
        if len(parts) == 2:
            catalog = self._fetchone("SELECT current_database()")[0]
            return [catalog, *parts]
        return parts

    def table_exists(self, fqn: str) -> bool:
        return self._fetchone(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?))",
            self._catalog_parts(fqn),
        )[0]

    def columns(self, fqn: str) -> list[ColumnInfo]:
        rows = self.connection.execute(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?) ORDER BY ordinal_position",
            self._catalog_parts(fqn),
        ).fetchall()
        if not rows:
            raise LookupError(f"Relation {self.resolve_fqn(fqn)!r} does not exist")
        return [
            ColumnInfo(name, data_type, nullable == "YES")
            for name, data_type, nullable in rows
        ]

    @contextmanager
    def _transaction(self):
        first = self._fetchone("SELECT current_transaction_id()")[0]
        second = self._fetchone("SELECT current_transaction_id()")[0]
        if first == second:
            yield
            return
        self._execute_command("BEGIN")
        try:
            yield
            self._execute_command("COMMIT")
        except BaseException:
            with suppress(BaseException):
                self._execute_command("ROLLBACK")
            raise

    def _validate_select(self, select_sql: str) -> None:
        try:
            statements = self.connection.extract_statements(select_sql)
        except duckdb.Error as exc:
            raise ValueError("Provide exactly one valid SELECT statement") from exc
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ValueError("Provide exactly one SELECT statement; no additional statements")

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None:
        self._validate_select(select_sql)
        target = _quote_fqn(self.resolve_fqn(fqn))
        with self._transaction():
            self._execute_command(f"CREATE OR REPLACE VIEW {target} AS {select_sql}")

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None:
        if mode not in self.capabilities.writes:
            raise ValueError(f"Unsupported write mode {mode!r}; expected {self.capabilities.writes}")
        self._validate_select(select_sql)
        target = _quote_fqn(self.resolve_fqn(fqn))
        if mode == "append":
            statement = self._append_statement(fqn, select_sql, target)
        else:
            statement = f"CREATE OR REPLACE TABLE {target} AS {select_sql}"
        with self._transaction():
            self._execute_command(statement)

    def _append_statement(self, fqn: str, select_sql: str, target: str) -> str:
        table = self._fetchone(
            "SELECT table_type FROM information_schema.tables "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?)",
            self._catalog_parts(fqn),
        )
        if table is None:
            raise ValueError(f"Cannot append: table {fqn!r} does not exist; create it first")
        if table[0] != "BASE TABLE":
            raise ValueError(f"Cannot append to {fqn!r}: use a base table, not a view")
        source = self.connection.sql(select_sql)
        names = [name.lower() for name in source.columns]
        columns = self.columns(fqn)
        if self.check_append_columns:
            self._validate_append_columns(fqn, names, columns)
        if self.check_append_types:
            self._validate_append_types(names, source, columns)
        ordered = ", ".join('"' + column.name.replace('"', '""') + '"' for column in columns)
        return f"INSERT INTO {target} ({ordered}) SELECT {ordered} FROM ({source.sql_query()})"

    @staticmethod
    def _validate_append_columns(
        fqn: str, names: list[str], columns: list[ColumnInfo]
    ) -> None:
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"Duplicate SELECT columns: {duplicates}; use unique aliases")
        target_names = {column.name.lower() for column in columns}
        missing = sorted(target_names - set(names))
        extra = sorted(set(names) - target_names)
        if missing or extra:
            raise ValueError(
                f"Append columns must match table {fqn!r}: missing {missing}, extra {extra}; "
                "select exactly the table columns"
            )

    @staticmethod
    def _validate_append_types(names, source, columns: list[ColumnInfo]) -> None:
        source_types = dict(zip(names, map(str, source.types), strict=True))
        for column in columns:
            source_type = source_types[column.name.lower()]
            if column.type != source_type:
                raise ValueError(
                    f"Column {column.name!r}: table type {column.type}, "
                    f"SELECT type {source_type}; cast explicitly in the SELECT"
                )
