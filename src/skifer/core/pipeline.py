"""Stateless orchestration shared by thin SQL connectors."""

from typing import Any

from skifer.core.authoring_policy import authoring_run_boundary
from skifer.core.connector import ExecutionResult
from skifer.core.ir import ParsedSchema
from skifer.core.sql_compiler import capability_report, compile_select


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


@authoring_run_boundary
def execute(
    parsed: ParsedSchema,
    connector: Any,
    *,
    allow_raw_sql: bool | None = None,
) -> ExecutionResult:
    """Compile and execute a pipeline through a connector."""
    return connector.execute_sql_with_metadata(
        compile(parsed, connector, allow_raw_sql=allow_raw_sql)
    )


@authoring_run_boundary
def publish(
    parsed: ParsedSchema,
    connector: Any,
    fqn: str,
    mode: str,
    *,
    allow_raw_sql: bool | None = None,
) -> None:
    """Compile and publish to ``fqn``; refuse conflicting sink target overrides."""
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

    if mode not in connector.capabilities.writes:
        raise PublicationRefused(
            f"Connector does not support write mode {mode!r}; supported modes: "
            f"{sorted(connector.capabilities.writes)}."
        )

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

    connector.write_table(
        fqn,
        compile(parsed, connector, allow_raw_sql=allow_raw_sql),
        mode,
    )
