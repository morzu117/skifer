"""Installed authoring resources, readable with importlib.resources."""

import json

from skifer.core.json_schema import generate_json_schema

# Both project instruction files receive the same managed block.
AGENT_BLOCKS = dict.fromkeys(("AGENTS.md", "CLAUDE.md"), "agent-block.md")


def pipeline_schema_json() -> str:
    """Render the canonical pipeline schema as JSON text, including its final newline."""
    return json.dumps(generate_json_schema(), indent=2) + "\n"
