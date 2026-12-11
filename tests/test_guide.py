import argparse
import re
import shlex
import shutil
import subprocess
import sys
from importlib import resources
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from skifer import cli
from skifer.authoring import AGENT_BLOCKS


def test_module_help_from_empty_directory(tmp_path):
    help_text = subprocess.check_output(
        [sys.executable, "-m", "skifer", "--help"], cwd=tmp_path, text=True,
    )
    assert "usage:" in help_text and "guide" in help_text


def test_installed_schema_matches_canonical_file(tmp_path):
    canonical = Path(__file__).resolve().parents[1] / "schemas" / "skifer-pipeline.schema.json"
    packaging = canonical.parents[1] / "packaging"
    installed = tmp_path / "installed"
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--no-deps", "--target", str(installed),
         str(packaging / "skifer-core"), str(packaging / "skifer")],
        check=True, cwd=tmp_path,
    )
    output = subprocess.check_output(
        [sys.executable, "-I", "-c",
         "import sys\n"
         "sys.path.insert(0, sys.argv[1])\n"
         "from skifer.authoring import pipeline_schema_json\n"
         "sys.stdout.buffer.write(pipeline_schema_json().encode('utf-8'))",
         str(installed)],
        cwd=tmp_path,
    )
    assert output == canonical.read_bytes()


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


def test_git_tracks_no_symlinks_under_src():
    root = Path(__file__).resolve().parents[1]
    if not shutil.which("git") or not (root / ".git").exists():
        pytest.skip("requires a Git checkout")
    entries = subprocess.check_output(["git", "ls-files", "-s", "-z", "--", "src/"], cwd=root)
    assert not [entry for entry in entries.split(b"\0") if entry.startswith(b"120000 ")]


def test_installed_guide_links_and_commands(monkeypatch):
    guide = resources.files("skifer.authoring").joinpath("GUIDE.md").read_text(encoding="utf-8")
    examples = re.findall(r"^ *(skifer [^\n]+)$", guide, re.MULTILINE)
    examples.extend(re.findall(r"`(skifer [^`\n]+)`", guide))
    targets = re.findall(r"\]\(([^)]+)\)", guide)
    targets.extend(re.findall(r"^ {0,3}\[[^\]]+\]:\s*(\S+)", guide, re.MULTILINE))
    # Also catch documentation paths formatted as inline code, as in the original guide.
    targets.extend(re.findall(r"`([^`\n]+\.md)`", guide))
    for page in ("yaml_spec", "strict_authoring", "getting_started"):
        assert f"https://github.com/morzu117/skifer/blob/main/docs/{page}.md" in targets
    for target in targets:
        if target.startswith("skifer "):
            examples.append(target)
        else:
            url = urlsplit(target)
            assert url.scheme == "https" and url.hostname, target

    # Check every example with the real CLI parser, then exit before dispatch.
    parse_args = argparse.ArgumentParser.parse_args

    def check_examples(parser):
        for command in examples:
            parse_args(parser, shlex.split(command)[1:])
        raise SystemExit(0)

    monkeypatch.setattr(sys, "argv", ["skifer"])
    monkeypatch.setattr(argparse.ArgumentParser, "parse_args", check_examples)
    with pytest.raises(SystemExit) as result:
        cli.main()
    assert result.value.code == 0


def test_generated_schema_matches_canonical_bytes():
    from skifer.authoring import pipeline_schema_json

    canonical = Path(__file__).resolve().parents[1] / "schemas" / "skifer-pipeline.schema.json"
    assert pipeline_schema_json().encode("utf-8") == canonical.read_bytes()
