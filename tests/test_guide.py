from importlib import resources
from pathlib import Path

from skifer import cli
from skifer.authoring import AGENT_BLOCKS


def test_installed_schema_matches_canonical_file():
    canonical = Path(__file__).resolve().parents[1] / "schemas" / "skifer-pipeline.schema.json"
    assert resources.files("skifer.authoring").joinpath(canonical.name).read_bytes() == canonical.read_bytes()


def test_both_agent_files_use_one_instruction_resource():
    assert set(AGENT_BLOCKS) == {"AGENTS.md", "CLAUDE.md"}
    agents = resources.files("skifer.authoring")
    assert AGENT_BLOCKS["AGENTS.md"] == AGENT_BLOCKS["CLAUDE.md"]
    block = agents.joinpath(AGENT_BLOCKS["AGENTS.md"]).read_text(encoding="utf-8")
    assert "skifer guide" in block and "skifer lint" in block


def test_missing_guide_names_resource(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(resources, "files", lambda package: tmp_path)
    assert cli.run_guide() == 1
    assert "skifer/authoring/GUIDE.md" in capsys.readouterr().err
