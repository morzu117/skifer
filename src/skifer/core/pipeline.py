"""Stateless orchestration shared by thin SQL connectors."""

from typing import Any

from skifer.core.connector import ExecutionResult
from skifer.core.ir import ParsedSchema
from skifer.core.sql_compiler import capability_report, compile_select


class PublicationRefused(ValueError):
    """Raised when a pipeline requires publication outside connector scope."""


def report(parsed: ParsedSchema, connector: Any):
    """Return the capability report for the connector's declared dialect."""
    return capability_report(parsed, connector.capabilities.dialect)


def compile(parsed: ParsedSchema, connector: Any) -> str:
    """Compile a pipeline for a connector, resolving every source through it."""
    return compile_select(
        parsed,
        resolve_table=connector.resolve_fqn,
        dialect=connector.capabilities.dialect,
    )


def execute(parsed: ParsedSchema, connector: Any) -> ExecutionResult:
    """Compile and execute a pipeline through a connector."""
    return connector.execute_sql_with_metadata(compile(parsed, connector))


def publish(parsed: ParsedSchema, connector: Any, fqn: str, mode: str) -> None:
    """Compile and publish to ``fqn``; refuse conflicting sink target overrides."""
    raw = parsed.raw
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

    connector.write_table(fqn, compile(parsed, connector), mode)
