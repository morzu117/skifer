"""Stateless orchestration shared by thin SQL connectors."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from skifer.core.authoring_policy import authoring_run_boundary
from skifer.core.authoring_policy import AuthoringPolicyError, enforce_authoring
from skifer.core.capability_matrix import Conditional, Status
from skifer.core.connector import ExecutionResult
from skifer.core.ir import ParsedSchema
from skifer.core.sql_compiler import capability_report, compile_select
from skifer.core.sql_compiler import SqlCompilationError


class PublicationRefused(ValueError):
    """Raised when a pipeline requires publication outside connector scope."""


def declared_observability_checks(raw: dict) -> list[str]:
    """Return sorted names or types for checks declared by ``observability``."""
    observability = raw.get("observability")
    if not isinstance(observability, dict):
        return []

    checks = []
    if observability.get("freshness"):
        checks.append("FreshnessCheck")
    volume = observability.get("volume")
    if volume:
        checks.append("VolumeCheck")
        if volume.get("variation_threshold") is not None:
            checks.append("VolumeVariationCheck")
    schema_drift = observability.get("schema_drift")
    if schema_drift and schema_drift.get("enabled", False):
        checks.append("SchemaDriftCheck")
    for custom in observability.get("custom_checks", []):
        name = custom.get("name")
        if isinstance(name, str) and name.strip():
            checks.append(name)
        elif "violations" in custom:
            checks.append("ViolationCountCheck")
        else:
            checks.append("CustomSqlCheck")
    return sorted(checks)


def report(parsed: ParsedSchema, connector: Any):
    """Return the capability report for the connector's declared dialect."""
    return capability_report(parsed, connector.capabilities.dialect)


@authoring_run_boundary
def compile(
    parsed: ParsedSchema,
    connector: Any,
    *,
    allow_raw_sql: bool | None = None,
) -> str:
    """Compile a pipeline for a connector, resolving every source through it."""
    return compile_select(
        parsed,
        resolve_table=connector.resolve_fqn,
        allow_raw_sql=allow_raw_sql,
        dialect=connector.capabilities.dialect,
    )


def check_join_cardinality(parsed, connector, allow_raw_sql=None):
    from skifer.core.sql_compiler import compile_join_checks

    if not any(j.check == "required" for j in parsed.joins):
        return
    for join, side, sql in compile_join_checks(
        parsed, connector.resolve_fqn, allow_raw_sql, dialect=connector.capabilities.dialect
    ):
        result = connector.execute_sql_with_metadata(sql)
        row, = connector.fetch_rows(result.dataframe, 1)
        join.verify_count(side, next(iter(row.values())))


@authoring_run_boundary
def execute(
    parsed: ParsedSchema,
    connector: Any,
    *,
    certification_store=None,
    allow_raw_sql: bool | None = None,
) -> ExecutionResult:
    """Compile and execute a pipeline through a connector."""
    from skifer.core.ir import certified_dependencies

    certified_dependencies(parsed, certification_store, getattr(connector, "resolve_fqn", None))
    sql = compile(parsed, connector, allow_raw_sql=allow_raw_sql)
    check_join_cardinality(parsed, connector, allow_raw_sql)
    return connector.execute_sql_with_metadata(sql)


def _check_publication(
    parsed: ParsedSchema, connector: Any, mode: str | None, *, require_mode: bool = False,
) -> None:
    raw = parsed.raw
    observability_checks = declared_observability_checks(raw)
    if observability_checks:
        raise PublicationRefused(
            "Connector publication cannot evaluate observability checks: "
            f"{', '.join(observability_checks)}; publish through SkiferEngine with a "
            "monitor, or remove them"
        )
    if raw.get("data_product") is not None:
        raise PublicationRefused(
            "A pipeline declaring 'data_product' must be published through SkiferEngine."
        )

    sink = raw.get("sink")
    if sink is not None and not isinstance(sink, dict):
        raise PublicationRefused(
            "Connector publication requires 'sink' to be a mapping or null."
        )
    if sink is not None and ("schema" in sink or "table" in sink):
        raise PublicationRefused(
            "The FQN passed to connector publication is authoritative; remove the "
            "sink schema/table override or publish through SkiferEngine."
        )
    if sink is not None and sink.get("type") != "delta":
        raise PublicationRefused(
            f"Connector publication does not support sink type {sink.get('type')!r}; "
            "only 'delta' is supported."
        )

    materialization = raw.get("materialization")
    if materialization is not None and materialization.get("type") != "table":
        raise PublicationRefused(
            "Connector publication supports only materialization type 'table', got "
            f"{materialization.get('type')!r}."
        )

    if require_mode and mode is None:
        raise PublicationRefused("publication requires a write mode")
    if mode not in connector.capabilities.writes:
        raise PublicationRefused(
            f"Connector does not support write mode {mode!r}; supported modes: "
            f"{sorted(connector.capabilities.writes)}."
        )


@authoring_run_boundary
def publish(
    parsed: ParsedSchema,
    connector: Any,
    fqn: str,
    mode: str,
    *,
    certification_store=None,
    allow_raw_sql: bool | None = None,
) -> None:
    """Compile and publish to ``fqn``; refuse conflicting sink target overrides."""
    _check_publication(parsed, connector, mode)
    sink = parsed.raw.get("sink")
    if sink is not None:
        try:
            guaranteed = connector.guarantees_table_format(fqn, mode, "delta")
        except Exception as exc:
            raise PublicationRefused(
                "Sink format 'delta' is not guaranteed for this write"
            ) from exc
        if guaranteed is not True:
            raise PublicationRefused(
                "Sink format 'delta' is not guaranteed for this write"
            )

    from skifer.core.ir import certified_dependencies

    certified_dependencies(parsed, certification_store, getattr(connector, "resolve_fqn", None))
    sql = compile(parsed, connector, allow_raw_sql=allow_raw_sql)
    check_join_cardinality(parsed, connector, allow_raw_sql)
    connector.write_table(fqn, sql, mode)


@dataclass(frozen=True)
class PreflightReport:
    authoring_ok: bool
    capabilities: Mapping[str, Status]
    blocking: tuple[str, ...]
    requires_destination: tuple[str, ...]
    sql: str | None

    @property
    def conditions(self) -> dict[str, str]:
        return {key: status.reason for key, status in self.capabilities.items()
                if isinstance(status, Conditional)}

    @property
    def ok(self) -> bool:
        return not self.blocking

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "authoring_ok": self.authoring_ok,
            "capabilities": {key: {"kind": status.kind, "reason": status.reason}
                             for key, status in self.capabilities.items()},
            "conditions": self.conditions,
            "blocking": list(self.blocking),
            "requires_destination": list(self.requires_destination),
            "sql": self.sql,
        }


def _guard_civil_identity_casts(sql, parsed):
    """Narrow DuckDB's conditional cast to a runtime-checked DATE identity."""
    civil_inputs = {b.column for b in parsed.calendar_period if b.calendar is None}
    if not civil_inputs:
        return None

    import sqlglot
    from sqlglot import exp

    tree = sqlglot.parse_one(sql, read="duckdb")
    guarded = False
    for cast in tree.find_all(exp.Cast):
        if not cast.to.is_type("DATE"):
            return None
        if isinstance(cast.this, exp.TimestampTrunc):
            continue  # Generated period result converted back to DATE.
        if (not isinstance(cast.this, exp.Column) or not isinstance(cast.parent, exp.Alias)
                or cast.parent.alias not in civil_inputs):
            return None
        # The type and value are checked in the publication statement itself.
        # A concurrent schema change cannot turn this into a coercion.
        guard = exp.If(
            this=exp.func("TYPEOF", cast.this.copy()).eq("DATE"),
            true=cast.this.copy(),
            false=exp.func("ERROR", exp.Literal.string("calendar_period requires DATE")),
        )
        cast.set("this", guard)
        guarded = True
    return tree.sql("duckdb") if guarded else None


@authoring_run_boundary
def preflight(
    parsed: ParsedSchema,
    connector: Any,
    *,
    action: str,
    mode: str | None = None,
    accepted_conditions: Iterable[str] = (),
    allow_raw_sql: bool = False,
) -> PreflightReport:
    """Assess one portable action without executing SQL or inspecting its destination."""
    if action not in ("compile", "execute", "publish"):
        raise ValueError(f"Unknown preflight action {action!r}.")

    blocking = []
    sql = None
    authoring_ok = True
    dialect = connector.capabilities.dialect
    try:
        # Keep the original policy diagnostic. The compiler translates it for v1 callers.
        enforce_authoring(parsed, allow_raw_sql=allow_raw_sql)
    except AuthoringPolicyError as exc:
        authoring_ok = False
        blocking.append(str(exc))
    else:
        try:
            # Includes the structural guards, refused capabilities and dialect-specific render.
            sql = compile(parsed, connector, allow_raw_sql=allow_raw_sql)
        except SqlCompilationError as exc:
            # Missing optional rendering dependencies are setup errors.
            if isinstance(exc.__cause__, Exception) and isinstance(exc.__cause__.__cause__, ImportError):
                raise ImportError(str(exc)) from exc
            blocking.append(str(exc))

    statuses = {}
    try:
        statuses = report(parsed, connector)
    except SqlCompilationError as exc:
        if str(exc) not in blocking:
            blocking.append(str(exc))
    conditions = {key for key, status in statuses.items() if isinstance(status, Conditional)}
    accepted = set(accepted_conditions)
    if action == "compile" and not blocking and dialect == "duckdb" and "op:cast" in conditions - accepted:
        guarded = _guard_civil_identity_casts(sql, parsed)
        if guarded is not None:
            sql = guarded
            accepted.add("op:cast")
    for key in sorted(conditions - accepted):
        blocking.append(f"Conditional capability '{key}' on '{dialect}': {statuses[key].reason}")
    for key in sorted(accepted - conditions):
        blocking.append(f"Accepted capability '{key}' is not conditional for this pipeline on '{dialect}'.")

    destination = []
    if action == "publish":
        try:
            _check_publication(parsed, connector, mode, require_mode=True)
        except PublicationRefused as exc:
            blocking.append(str(exc))
        destination.extend(("write permissions", "target existence and format"))
        sink = parsed.raw.get("sink")
        if isinstance(sink, dict) and sink.get("type") == "delta":
            destination.append("guarantees_table_format for delta")
    return PreflightReport(
        authoring_ok=authoring_ok,
        capabilities=MappingProxyType(statuses),
        blocking=tuple(blocking),
        requires_destination=tuple(destination),
        sql=None if blocking else sql,
    )
