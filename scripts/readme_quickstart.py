"""Executable blocks shared by the offline tests and the wheel recipe."""

import re
from pathlib import Path

README = Path(__file__).resolve().parents[1] / "README.md"
BLOCK = re.compile(
    r"^<!-- ([\w-]+):begin -->\n```(\w+)\n([\s\S]*?)^```\n<!-- \1:end -->$", re.M
)


def readme_blocks():
    text = README.read_text(encoding="utf-8")
    quickstart = text.split("## Quick start with the authoring kit\n", 1)[1].split(
        "\n## ", 1
    )[0]
    matches = list(BLOCK.finditer(quickstart))
    assert [(m[1], m[2]) for m in matches] == [
        ("install", "bash"), ("prepare", "bash"), ("edit-orders", "diff"),
        ("select-provider", "bash"), ("publish", "python"), ("run-script", "bash"), ("preview", "text"),
        ("rule-example", "python"),
    ]
    assert "```" not in BLOCK.sub("", quickstart), "Unmarked quick-start block"
    assert quickstart.count("```") == 2 * len(matches)
    assert text.count(":begin -->") == text.count(":end -->") == len(matches)
    return {m[1]: m[3] for m in matches}


def quickstart_script(parts):
    return (
        parts["prepare"]
        + "patch schemas/silver/orders.yaml <<'PATCH'\n" + parts["edit-orders"] + "PATCH\n"
        + parts["select-provider"]
        + "cat > run_orders.py <<'PYTHON'\n" + parts["publish"] + "PYTHON\n"
        + parts["run-script"]
    )
