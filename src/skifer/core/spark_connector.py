"""Connector contract adapter for an existing :class:`SparkBackend`."""

from __future__ import annotations

from typing import Any

from skifer.core.connector import (
    ColumnInfo,
    ConnectorCapabilities,
    ExecutionResult,
    WriteMode,
)


def _parts(name: str) -> list[str]:
    if not isinstance(name, str) or any(char in name for char in "`\"'[]"):
        raise ValueError(f"Expected an unquoted relation name: {name!r}")
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or any(not part.strip() for part in parts):
        raise ValueError(f"Expected one to three non-empty name parts: {name!r}")
    return parts


class SparkConnector:
    """Expose Spark/Delta through Skifer's narrow connector contracts."""

    capabilities = ConnectorCapabilities("databricks", {"overwrite", "append"})
    append_checks_types = True
    joins_caller_transaction = False
    supports_caller_transactions = False

    def __init__(
        self,
        backend: Any,
        *,
        schema: str = "default",
        catalog: str | None = None,
    ) -> None:
        if len(_parts(schema)) != 1:
            raise ValueError("schema must be one unquoted identifier")
        if catalog is not None and len(_parts(catalog)) != 1:
            raise ValueError("catalog must be one unquoted identifier or None")
        self.backend = backend
        self.schema = schema
        self.catalog = catalog

    def engine_version(self) -> str:
        return self.backend.spark.version

    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult:
        return ExecutionResult(
            dataframe=self.backend.execute_sql(sql),
            statement_id=None,
            metadata={"dialect": self.capabilities.dialect},
        )

    def fetch_rows(self, result: Any, limit: int) -> list[dict[str, Any]]:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        columns = list(result.columns)
        duplicates = sorted({name for name in columns if columns.count(name) > 1})
        if duplicates:
            raise ValueError(f"Duplicate result columns: {duplicates}; use unique aliases")
        return [row.asDict(recursive=True) for row in result.limit(limit).collect()]

    def resolve_fqn(self, name: str) -> str:
        parts = _parts(name)
        if len(parts) == 1:
            parts = [self.schema, *parts]
        if len(parts) == 2 and self.catalog is not None:
            parts = [self.catalog, *parts]
        return ".".join(parts)

    def _catalog_parts(self, fqn: str) -> tuple[str | None, str, str]:
        parts = _parts(self.resolve_fqn(fqn))
        if len(parts) == 2:
            return None, parts[0], parts[1]
        if len(parts) == 3:
            return parts[0], parts[1], parts[2]
        raise ValueError(f"Expected a table name qualified with a schema: {fqn!r}")

    def _quoted_fqn(self, fqn: str) -> str:
        catalog, schema, table = self._catalog_parts(fqn)
        return self.backend.build_fqn(catalog, schema, table)

    def table_exists(self, fqn: str) -> bool:
        return self.backend.table_exists(*self._catalog_parts(fqn))

    def columns(self, fqn: str) -> list[ColumnInfo]:
        if not self.table_exists(fqn):
            raise LookupError(f"Relation {self.resolve_fqn(fqn)!r} does not exist")
        fields = self.backend.read_table(self._quoted_fqn(fqn)).schema.fields
        return [
            ColumnInfo(
                name=field.name,
                type=field.dataType.simpleString(),
                nullable=field.nullable,
            )
            for field in fields
        ]

    def _validate_select(self, select_sql: str) -> None:
        from pyspark.errors import AnalysisException, ParseException

        try:
            self.backend.sql(f"SELECT * FROM ({select_sql}) LIMIT 0")
        except (AnalysisException, ParseException) as exc:
            raise ValueError("Provide exactly one valid SELECT statement") from exc

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None:
        self._validate_select(select_sql)
        self.backend.execute_sql(
            f"CREATE OR REPLACE VIEW {self._quoted_fqn(fqn)} AS {select_sql}"
        )

    def guarantees_table_format(
        self, fqn: str, mode: WriteMode, table_format: str
    ) -> bool:
        if table_format != "delta":
            return False
        if mode == "overwrite":
            return True
        if mode != "append":
            return False
        try:
            if not self.table_exists(fqn):
                return False
            table = self.backend.spark.catalog.getTable(self.resolve_fqn(fqn))
            if "VIEW" in table.tableType.upper():
                return False
            detail = self.backend.sql(
                f"DESCRIBE DETAIL {self._quoted_fqn(fqn)}"
            ).select("format").first()
            return detail is not None and detail["format"].casefold() == "delta"
        except Exception:
            return False

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None:
        if mode not in self.capabilities.writes:
            raise ValueError(
                f"Unsupported write mode {mode!r}; expected {self.capabilities.writes}"
            )
        self._validate_select(select_sql)
        dataframe = self.backend.sql(select_sql)
        target = self._quoted_fqn(fqn)
        if mode == "overwrite":
            dataframe.write.format("delta").mode("overwrite").option(
                "overwriteSchema", "true"
            ).saveAsTable(target)
            return
        self._append_table(fqn, dataframe)

    def _append_table(self, fqn: str, dataframe: Any) -> None:
        if not self.table_exists(fqn):
            raise ValueError(f"Cannot append: table {fqn!r} does not exist; create it first")
        table = self.backend.spark.catalog.getTable(self.resolve_fqn(fqn))
        if "VIEW" in table.tableType.upper():
            raise ValueError(f"Cannot append to {fqn!r}: use a base table, not a view")

        target_columns = self.columns(fqn)
        source_fields = dataframe.schema.fields
        source_names = [field.name.casefold() for field in source_fields]
        duplicates = sorted(
            {name for name in source_names if source_names.count(name) > 1}
        )
        if duplicates:
            raise ValueError(f"Duplicate SELECT columns: {duplicates}; use unique aliases")

        target_names = {column.name.casefold() for column in target_columns}
        missing = sorted(target_names - set(source_names))
        extra = sorted(set(source_names) - target_names)
        if missing or extra:
            raise ValueError(
                f"Append columns must match table {fqn!r}: missing {missing}, "
                f"extra {extra}; select exactly the table columns"
            )

        source_types = {
            field.name.casefold(): field.dataType.simpleString()
            for field in source_fields
        }
        for column in target_columns:
            source_type = source_types[column.name.casefold()]
            if column.type != source_type:
                raise ValueError(
                    f"Column {column.name!r}: table type {column.type}, "
                    f"SELECT type {source_type}; cast explicitly in the SELECT"
                )

        ordered = dataframe.select(*[column.name for column in target_columns])
        ordered.write.mode("append").insertInto(self.resolve_fqn(fqn))
