"""Installed authoring resources, readable with importlib.resources."""

# Both project instruction files receive the same managed block.
AGENT_BLOCKS = dict.fromkeys(("AGENTS.md", "CLAUDE.md"), "agent-block.md")
