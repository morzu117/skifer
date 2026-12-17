"""Narrow SQL connector contracts; no runtime or DataFrame dependency."""

from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, runtime_checkable

from skifer.core.dialect import TARGETS

WRITE_MODES = ("overwrite", "append")
WriteMode = Literal["overwrite", "append"]
CONTRACT_VERSION = 1


@dataclass(frozen=True)
class ExecutionResult:
    """Optional backend hook result; ``execute_sql`` remains unchanged."""

    dataframe: Any
    statement_id: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ColumnInfo:
    """A catalog column, with unknown nullability represented by None."""

    name: str
    type: str
    nullable: bool | None = None


@dataclass(frozen=True)
class ConnectorCapabilities:
    """Declared contract version, dialect and supported write modes."""

    dialect: str
    writes: frozenset[str]
    contract_version: int = CONTRACT_VERSION

    def __post_init__(self):
        object.__setattr__(self, "writes", frozenset(self.writes))
        if not self.writes.issubset(WRITE_MODES):
            raise ValueError(f"Unsupported write modes {self.writes!r}; expected modes from {WRITE_MODES}.")
        if self.dialect not in TARGETS:
            raise ValueError(f"Unknown SQL dialect {self.dialect!r}; expected one of {TARGETS}.")


def execution_engine_version(connector) -> str:
    """Optional engine_version() hook for Atlas certification, independent of contract v1."""
    method = getattr(connector, "engine_version", None)
    if method is None:
        return "unpinned"
    version = method()
    if not isinstance(version, str) or not version.strip():
        raise ValueError("Connector engine_version() must return a non-empty string.")
    return version


@runtime_checkable
class ExecutionContract(Protocol):
    """Execute SQL and transfer ownership of its native result to the caller.

    ``ExecutionResult.dataframe`` is the exact native result object produced by
    the platform.  The connector must keep it usable until the caller passes it
    to :class:`RowsContract` or releases it by the platform's documented means.
    ``statement_id`` is the identifier returned by the platform, or ``None``
    when the platform returns none; a connector must never manufacture one.
    """

    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult: ...


@runtime_checkable
class RowsContract(Protocol):
    """Read and release a native execution result through one bounded operation.

    ``result`` is the object returned by ``execute_sql`` or stored in
    ``ExecutionResult.dataframe``.  ``fetch_rows`` returns at most ``limit``
    rows as dictionaries whose keys are strings and whose values are native
    Python values.  It raises ``ValueError`` before reading when ``limit < 0``
    and releases the native resource, including a cursor, before returning or
    raising.  A result passed to this method is consumed and must not be reused.

    Platform-returned column names must not contain exact duplicates;
    ``fetch_rows`` raises ``ValueError`` before reading when they do.  The
    comparison preserves the platform's casing: differently cased names remain
    distinct unless the platform itself folds them to the same value.
    """

    def fetch_rows(self, result: Any, limit: int) -> list[dict[str, Any]]: ...


@runtime_checkable
class CatalogContract(Protocol):
    """Inspect tables and resolve literal, unquoted object names.

    Every ``name`` or ``fqn`` accepted or returned by this contract contains
    one to three non-empty dot-separated components.  Components are literal,
    not SQL fragments: any quoting character or quoting delimiter (including
    single quotes, double quotes, backticks and square brackets) is refused.
    ``columns`` raises ``LookupError`` for an unknown object; ``table_exists``
    returns ``False`` for one.
    """

    def table_exists(self, fqn: str) -> bool: ...

    def columns(self, fqn: str) -> list[ColumnInfo]: ...

    def resolve_fqn(self, name: str) -> str: ...


@runtime_checkable
class PublicationContract(Protocol):
    """Atomically publish SQL results to literal, unquoted object names.

    Every ``fqn`` contains one to three non-empty dot-separated components;
    any quoting character or quoting delimiter (including single quotes,
    double quotes, backticks and square brackets) is refused.  A publication
    either becomes fully visible or leaves the previous object unchanged.
    It never commits a transaction opened by its caller: a connector must
    document whether it joins that transaction without committing it or
    refuses publication while it is active.
    A platform without caller-side multi-statement transactions declares that
    limitation, and only publication atomicity applies.

    Callers validate ``mode`` against ``WRITE_MODES`` and the connector's
    declared writes before calling ``write_table``.  ``append`` requires the
    exact same column names as the target, including no missing or additional
    columns.  The connector must document whether it also checks column types.
    """

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None: ...

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None: ...
