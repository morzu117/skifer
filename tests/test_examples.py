"""The examples in examples/ must actually run.

Documentation that is never executed drifts silently: an example is only useful
if the reader can trust that it does today what it says it does. Running them
here means a broken example fails the build like any other regression.

They run in a SUBPROCESS, exactly as the READMEs tell a reader to run them
(`python examples/<name>/run.py`). In-process execution was both less faithful
and actively harmful: the engine reconfigures global logging on startup, which
silently broke `caplog` capture for every test that ran afterwards.
"""

from __future__ import annotations

from functools import lru_cache
from importlib import import_module
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from uuid import UUID

import pytest
import yaml

from scripts.installed_duckdb import CONNECTOR_SHA, CONNECTOR_URL
from scripts.readme_quickstart import quickstart_script, readme_blocks as _readme_blocks


REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLES_DIR = REPO_ROOT / "examples"


def _require_connector():
    try:
        import_module("skifer_duckdb")
    except ImportError as error:
        pytest.fail(
            'Install the example connector with pip install --no-deps '
            f'"skifer-duckdb @ {CONNECTOR_URL}{CONNECTOR_SHA}" ({error})'
        )


def _example_scripts() -> list[Path]:
    return sorted(EXAMPLES_DIR.glob("*/run.py"))


@lru_cache(maxsize=None)
def _run(script: Path) -> subprocess.CompletedProcess:
    """One subprocess per example, cached so the assertions below share a single run.

    Each example gets its own process on purpose. A reader runs one example alone, so
    that is how the suite must run them: a shared process would let an example pass
    only because a previous one had started Spark or registered a rule for it.
    """
    if script.parent.name == "28_authoring_kit":
        _require_connector()
    return subprocess.run(
        [sys.executable, str(script)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )


def _failure(script: Path, completed: subprocess.CompletedProcess) -> str:
    return (
        f"{script.parent.name} failed:\n"
        f"{completed.stdout[-3000:]}\n{completed.stderr[-3000:]}"
    )


def _dev_env():
    # The editable development distribution contains the split core. Use the
    # already provisioned connector and dependencies, without consulting an index.
    _require_connector()
    return {
        **os.environ,
        "PIP_CONFIG_FILE": os.devnull,
        "PIP_FIND_LINKS": "",
        "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"],
        "PIP_NO_INDEX": "1",
        "PIP_NO_DEPS": "1",
    }


@lru_cache(maxsize=1)
def _run_readme_quickstart():
    parts = _readme_blocks()
    with tempfile.TemporaryDirectory(prefix="skifer-readme-") as work:
        return subprocess.run(
            ["bash", "-ec", quickstart_script(parts)], cwd=work, env=_dev_env(),
            capture_output=True, text=True, timeout=300,
        )


def test_readme_install_commands():
    assert _readme_blocks()["install"] == (
        'python -m pip install -e ".[dev,dialects]"\n'
        f'python -m pip install --no-deps "skifer-duckdb @ {CONNECTOR_URL}{CONNECTOR_SHA}"\n'
    )


def test_readme_uses_installed_example(tmp_path):
    completed = _run_readme_quickstart()
    assert completed.returncode == 0, completed.stderr
    parts = _readme_blocks()
    assert completed.stdout.splitlines()[-1] == parts["preview"].strip()
    subprocess.run([sys.executable, "-c", parts["rule-example"]], cwd=tmp_path, check=True)


def test_readme_quickstart_executes_as_shown():
    completed = _run_readme_quickstart()
    assert completed.returncode == 0, completed.stdout + completed.stderr


def test_quickstart_returns_run_id_and_expected_rows():
    completed = _run_readme_quickstart()
    assert completed.returncode == 0, completed.stderr
    run, rows = completed.stdout.splitlines()[-2:]
    run_id, target = run.split()
    assert str(UUID(run_id)) == run_id
    assert target == "silver.orders"
    assert rows == "[{'order_id': 2, 'amount': 20}]"


def test_generated_notebook_from_project_subdirectory(tmp_path):
    env = {**_dev_env(), "SKIFER_PROVIDER": "duckdb"}
    subprocess.run(["skifer", "init"], cwd=tmp_path, env=env, check=True)
    # Outside the home directory, open_project() climbs only within a Git repository.
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    nested = tmp_path / "notebooks"
    nested.mkdir()
    notebook = json.loads((tmp_path / "orders.ipynb").read_text())
    cells = ["".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"]
    code = "\n".join(cells)
    assert code.strip() == _readme_blocks()["publish"].strip()
    stdout = subprocess.check_output([sys.executable, "-c", code], cwd=nested, env=env, text=True)
    assert stdout.splitlines()[-1] == "[{'order_id': 1, 'amount': 12}]"


def test_readme_rule_example_is_the_rule_example_05_runs():
    runnable_rules = (EXAMPLES_DIR / "05_rules_join_aggregate" / "rules.py").read_text()
    assert _readme_blocks()["rule-example"] in runnable_rules


def test_every_example_directory_has_a_runnable_entry_point():
    """A directory that documents itself but cannot be run is the failure mode."""
    documented = sorted(path.parent for path in EXAMPLES_DIR.glob("*/README.md"))
    runnable = sorted(path.parent for path in _example_scripts())

    assert documented == runnable, (
        "Every example directory needs both a README.md and a run.py."
    )


@pytest.mark.parametrize(
    "script", _example_scripts(), ids=lambda path: path.parent.name
)
def test_example_runs(script: Path):
    """Run the example the way the README says to, and fail loudly if it does not."""
    completed = _run(script)

    assert completed.returncode == 0, _failure(script, completed)
    assert completed.stdout.strip(), (
        f"{script.parent.name} produced no output to explain itself."
    )


EXPECTED_OUTPUT_HEADING = "## What you should see"


def _expected_fragments(readme: Path) -> list[str]:
    """The lines a README promises, taken from its `What you should see` block.

    A line is matched as a fragment, not compared for equality: real output carries
    timestamps, sandbox suffixes and Spark chatter that no README should pin down.
    Anything after `...` on a line is dropped, so a README can elide a varying tail.
    """
    lines = readme.read_text(encoding="utf-8").splitlines()
    try:
        start = lines.index(EXPECTED_OUTPUT_HEADING)
    except ValueError:
        return []

    fenced, inside = [], False
    for line in lines[start + 1 :]:
        if line.startswith("```"):
            if inside:
                break
            inside = True
            continue
        if inside:
            fenced.append(line)

    fragments = []
    for line in fenced:
        fragment = line.split("...")[0].strip()
        if fragment:
            fragments.append(fragment)
    return fragments


def test_every_example_documents_the_output_it_produces():
    """An example that still runs while printing something else has gone stale silently."""
    undocumented = sorted(
        script.parent.name
        for script in _example_scripts()
        if not _expected_fragments(script.parent / "README.md")
    )

    assert not undocumented, (
        "These examples promise no output under "
        f"'{EXPECTED_OUTPUT_HEADING}': {', '.join(undocumented)}"
    )


@pytest.mark.parametrize(
    "script", _example_scripts(), ids=lambda path: path.parent.name
)
def test_example_prints_what_its_readme_promises(script: Path):
    """The README is the contract a reader checks their own run against."""
    completed = _run(script)
    assert completed.returncode == 0, _failure(script, completed)

    missing = [
        fragment
        for fragment in _expected_fragments(script.parent / "README.md")
        if fragment not in completed.stdout
    ]
    assert not missing, (
        f"{script.parent.name} no longer prints what its README promises.\n"
        f"Missing: {missing}\n"
        f"Actual output:\n{completed.stdout[-3000:]}"
    )


DOCS_DIR = REPO_ROOT / "docs"

# Working artifacts, not reader documentation. Kept in step with mkdocs.yml's
# exclude_docs: a plan that happens to mention an example does not make that
# example findable, because plans are not published.
UNPUBLISHED_DOC_TREES = ("roadmap", "reviews")


def _reader_documentation() -> list[Path]:
    return [
        page
        for page in DOCS_DIR.rglob("*.md")
        if not any(tree in page.relative_to(DOCS_DIR).parts for tree in UNPUBLISHED_DOC_TREES)
        and page.name != "ROADMAP_EVOLUTION.md"
    ]


def test_every_example_is_reachable_from_the_documentation():
    """An example nobody can find from the docs is an example nobody runs.

    The suite already proves each example works. This proves a reader has a path
    to it: the same failure the MkDocs navigation guard exists to prevent, one
    directory over.
    """
    published = "\n".join(
        page.read_text(encoding="utf-8") for page in _reader_documentation()
    )

    unreachable = sorted(
        script.parent.name
        for script in _example_scripts()
        if script.parent.name not in published
    )

    assert not unreachable, (
        "Examples no documentation page points to: " + ", ".join(unreachable)
    )


METRIC_CANDIDATES = EXAMPLES_DIR / "25_metric_candidates"


def _tree_status(path: Path) -> str:
    return subprocess.run(
        ["git", "status", "--porcelain", "--ignored", "--untracked-files=all", "--", str(path)],
        cwd=REPO_ROOT, capture_output=True, text=True, check=True,
    ).stdout


def test_metric_candidates_example_leaves_tree_clean():
    """Plan 44, S10-R2: stores, tables, drafts and reports go to a temporary directory.

    A fresh run, not the cached one: the snapshot must be taken before it starts.
    """
    before = _tree_status(METRIC_CANDIDATES)
    script = METRIC_CANDIDATES / "run.py"
    completed = subprocess.run([sys.executable, str(script)], cwd=REPO_ROOT,
                               capture_output=True, text=True, timeout=600)
    assert completed.returncode == 0, _failure(script, completed)
    assert _tree_status(METRIC_CANDIDATES) == before

    steps = [line[:4] for line in completed.stdout.splitlines() if line[:1] == "["
             and line[3:4] == "]" and line[1:3].isdigit()]
    assert list(dict.fromkeys(steps)) == [f"[{n:02d}]" for n in range(1, 9)]


def test_atlas_example_ships_the_reference_export():
    fixture = REPO_ROOT / "tests/fixtures/atlas"
    example = EXAMPLES_DIR / "29_atlas_liaison"
    manifest = yaml.safe_load((fixture / "export.yaml").read_bytes())
    paths = {"export.yaml", *(artifact["path"] for artifact in manifest["artifacts"])}
    delivered = example / "export"
    assert {p.relative_to(delivered).as_posix() for p in delivered.rglob("*") if p.is_file()} == paths
    for path in sorted(paths):
        assert (delivered / path).read_bytes() == (fixture / path).read_bytes(), path


def _run_atlas_recette(env_overrides):
    script = EXAMPLES_DIR / "29_atlas_liaison" / "run.py"
    return script, subprocess.run([sys.executable, str(script)], cwd=REPO_ROOT, capture_output=True, text=True,
                                  timeout=600, env={**os.environ, **env_overrides})


def test_atlas_recette_publishes_a_fresh_export_into_a_kept_file(tmp_path):
    pytest.importorskip("skifer_duckdb.certified_publication", reason="requires the 49.11 certified pilot")
    duckdb = pytest.importorskip("duckdb")
    export = tmp_path / "export"
    shutil.copytree(EXAMPLES_DIR / "29_atlas_liaison" / "export", export)
    kept = tmp_path / "publication.duckdb"
    script, completed = _run_atlas_recette({"ATLAS_EXPORT": str(export), "RECETTE_DUCKDB": str(kept)})
    assert completed.returncode == 0, _failure(script, completed)
    with duckdb.connect(str(kept), read_only=True) as connection:
        assert connection.execute(
            "SELECT entite, COUNT(*) FROM reports.revenu_net GROUP BY entite ORDER BY entite"
        ).fetchall() == [("A", 2), ("B", 1)]

    script, again = _run_atlas_recette({"RECETTE_DUCKDB": str(kept)})
    assert again.returncode != 0 and "RECETTE_DUCKDB existe déjà" in again.stderr


def test_atlas_recette_reads_the_export_it_is_given(tmp_path):
    export = tmp_path / "export"
    export.mkdir()
    script, completed = _run_atlas_recette({"ATLAS_EXPORT": str(export)})
    assert completed.returncode != 0
    assert "Export Atlas valide" not in completed.stdout
