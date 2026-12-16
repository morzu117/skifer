"""Project-owned additions to a delivered semantic model."""
from __future__ import annotations

import copy
from pathlib import Path

from .domain import parse_entities
from .validator import SemanticValidator


def merge_extension(model: dict, extension: dict, path: Path, model_key: str) -> dict:
    """Return a validated model without modifying either input document."""
    def refuse(message):
        raise ValueError(f"{path.name}: {message}")

    if not isinstance(extension, dict):
        refuse("expected a mapping with extends")
    unexpected = extension.keys() - {"extends", "entities", "relationships"}
    if unexpected:
        refuse(f"unknown extension key {next(iter(unexpected))!r}")
    if extension.get("extends") != model_key or model_key != (model.get("key") or model.get("name")):
        refuse(f"extends must match the model key '{model_key}'")
    if not (extension.get("entities") or extension.get("relationships")):
        refuse("declare at least one entry in entities or relationships")

    # Deep copy: the delivered model stays cached and must never share a nested object.
    merged = copy.deepcopy(model)
    for block, fields in (
        ("entities", {"name", "type", "key"}),
        ("relationships", {"name", "from_entity", "to_model", "to_entity",
                           "cardinality", "join_type", "verified_by_contract"}),
    ):
        if block not in extension:
            continue
        additions = extension[block]
        if not isinstance(additions, list):
            refuse(f"{block} must be a list")
        for index, item in enumerate(additions):
            if not isinstance(item, dict):
                refuse(f"{block}[{index}] must be a mapping")
            extra = item.keys() - fields
            if extra:
                refuse(f"{block}[{index}] has unknown key {next(iter(extra))!r}")
            if block == "entities" and item.get("type") != "foreign":
                refuse(f"entities[{index}].type must be foreign")
        existing = model.get(block)
        if existing is not None and not isinstance(existing, list):
            refuse(f"{block} in the model must be a list")
        merged[block] = [*(merged.get(block) or []), *copy.deepcopy(additions)]

    result = SemanticValidator().validate_yaml({"models": [merged]})
    if result.errors:
        refuse(" ".join(result.errors))
    # Entity keys are physical columns: the planner emits them in the JOIN.
    columns = {dim["sql"] for dim in model["dimensions"]}
    for entity in parse_entities(extension):
        for column in entity.key_columns:
            if column not in columns:
                refuse(f"entities.{entity.name}.key: '{column}' is not a dimension column")
    return merged
