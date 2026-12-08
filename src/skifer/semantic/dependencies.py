"""Deterministic semantic-model dependency resolution."""

from __future__ import annotations

from dataclasses import dataclass


class BoundModel(dict):
    """Query-local model whose table is the identity supplied by its connector."""

    def __init__(self, model, resolve_fqn):
        super().__init__(model, table=resolve_fqn(model["table"]))
        self.resolve_fqn = resolve_fqn


@dataclass(frozen=True)
class SemanticDependency:
    dataset: str
    contract_version: str | None = None
    definition_hash: str | None = None


def resolve_dependencies(model: dict) -> tuple[SemanticDependency, ...]:
    """Resolve the physical dataset declared by the current semantic model schema."""
    table = model.get("table")
    if not table:
        return ()

    return (SemanticDependency(dataset=table),)
