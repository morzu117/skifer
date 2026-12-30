"""Public starter project behavior, including byte-preserving conflict preflight."""

import ast
import hashlib
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest

from scripts.evaluate_authoring import scan_project
from skifer import project_init
from skifer.authoring import pipeline_schema_json


def cli(cwd, *args):
    return subprocess.run(
        [sys.executable, "-c", "from skifer.cli import main; main()", *args], cwd=cwd,
        capture_output=True, text=True,
    )


def snapshot(root):
    return {path.relative_to(root): path.read_bytes() if path.is_file() else None
            for path in root.rglob("*")}


def test_init_is_idempotent(tmp_path):
    root = tmp_path / "new" / "project"
    assert cli(tmp_path, "init", str(root)).returncode == 0
    assert json.loads((root / project_init.MANIFEST).read_bytes())["providers"] == ["duckdb", "spark"]
    before = snapshot(root)
    assert cli(root, "init").returncode == 0
    assert cli(root, "init", "--update").returncode == 0
    assert snapshot(root) == before


def test_init_never_writes_a_dotenv_and_ignores_it(tmp_path):
    project_init.init_project(tmp_path)
    assert not (tmp_path / ".env").exists()
    assert (tmp_path / ".gitignore").read_text().splitlines().count(".env") == 1
    names = (tmp_path / ".env.template").read_text().splitlines()
    assert "SKIFER_PROVIDER=" in names
    names.remove("# Choose SKIFER_PROVIDER=spark or SKIFER_PROVIDER=duckdb.")
    assert all(re.fullmatch(r"[A-Z][A-Z_0-9]*=", line) for line in names)
    (tmp_path / ".env").write_bytes(b"# private\r\n")
    project_init.init_project(tmp_path, update=True)
    assert (tmp_path / ".env").read_bytes() == b"# private\r\n"


def test_update_preserves_human_text(tmp_path, monkeypatch):
    (tmp_path / "notes").mkdir()
    (tmp_path / "notes/plan.md").write_bytes(b"first draft")
    (tmp_path / ".gitignore").write_bytes(b"*.tmp\r\n.env\r\n")
    settings = tmp_path / ".vscode/settings.json"
    settings.parent.mkdir()
    settings.write_text('{"editor.tabSize": 4, "yaml.schemas": {"custom": ["other/*.yaml"]}}')
    path = tmp_path / "AGENTS.md"
    path.write_bytes(b"human preface\r\n")
    before = snapshot(tmp_path)
    refusal = cli(tmp_path, "init")
    assert refusal.returncode == 3 and str(tmp_path) in refusal.stderr
    assert snapshot(tmp_path) == before
    project_init.init_project(tmp_path, update=True)
    block = (tmp_path / "CLAUDE.md").read_bytes()
    assert path.read_bytes() == b"human preface\r\n" + block
    for name in ("CLAUDE.md", "AGENTS.md"):
        with (tmp_path / name).open("ab") as output:
            output.write(b"human suffix\r\n")
    editor = json.loads(settings.read_bytes())
    assert editor["editor.tabSize"] == 4
    assert editor["yaml.schemas"]["custom"] == ["other/*.yaml"]
    editor["yaml.schemas"]["another"] = "elsewhere/**/*.yaml"
    settings.write_text(json.dumps(editor))

    original = snapshot(tmp_path)
    monkeypatch.setattr(project_init, "pipeline_schema_json", lambda: '{"new": true}\n')
    project_init.init_project(tmp_path, update=True)
    refreshed = snapshot(tmp_path)
    changed = {p for p in refreshed if original[p] != refreshed[p]}
    assert changed == {Path(project_init.MANIFEST), Path(project_init.SCHEMA)}
    assert (tmp_path / project_init.SCHEMA).read_text() == '{"new": true}\n'
    assert (tmp_path / ".gitignore").read_bytes() == b"*.tmp\r\n.env\r\n"


@pytest.mark.parametrize("name", ["config.yaml", "GUIDE.md", "AGENTS.md", ".vscode/settings.json"])
def test_conflict_writes_nothing(tmp_path, name):
    project_init.init_project(tmp_path)
    path = tmp_path / name
    old = path.read_bytes()
    if name == "AGENTS.md":
        path.write_bytes(old.replace(b"Start with", b"Begin with"))
    elif name.endswith(".json"):
        path.write_bytes(old.replace(b"schemas/**/*.yaml", b"**/*.yaml"))
    else:
        path.write_bytes(old + b"\n# human edit\n")
    before = snapshot(tmp_path)
    result = cli(tmp_path, "init", "--update")
    assert result.returncode == 3 and name in result.stderr
    assert snapshot(tmp_path) == before


@pytest.mark.parametrize("markers", [[], ["begin"], ["end"], ["end", "begin"],
                                      ["begin", "begin", "end"], ["begin", "end", "end"]])
def test_inconsistent_markers_name_conflict(tmp_path, markers):
    project_init.init_project(tmp_path)
    (tmp_path / "CLAUDE.md").write_text("\n".join(f"<!-- skifer:{m} -->" for m in markers))
    # A previous wheel installed a different guide. Its eligible upgrade
    # must stay pending when the later instruction block fails preflight.
    guide = tmp_path / "GUIDE.md"
    guide.write_bytes(b"previous guide")
    manifest = tmp_path / project_init.MANIFEST
    state = json.loads(manifest.read_bytes())
    state["sha256"]["GUIDE.md"] = hashlib.sha256(guide.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(state))
    before = snapshot(tmp_path)
    result = cli(tmp_path, "init", "--update")
    assert result.returncode == 3 and "CLAUDE.md" in result.stderr
    assert snapshot(tmp_path) == before


def test_generated_pipeline_and_editor_schema(tmp_path):
    project_init.init_project(tmp_path)
    settings = json.loads((tmp_path / ".vscode/settings.json").read_bytes())
    assert settings == {"yaml.schemas": {"./.skifer/pipeline.schema.json": "schemas/**/*.yaml"}}
    assert (tmp_path / ".skifer/pipeline.schema.json").read_text() == pipeline_schema_json()
    result = cli(tmp_path, "validate", "schemas/silver/orders.yaml")
    assert result.returncode == 0 and "1 passed" in result.stdout
    result = cli(tmp_path, "lint")
    assert result.returncode == 0 and "0 error(s)" in result.stdout


def test_generated_python_imports_only_public_skifer_names(tmp_path):
    assert cli(tmp_path, "init").returncode == 0
    for path in tmp_path.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names = [f"{node.module}.{alias.name}" for alias in node.names]
            else:
                continue
            for name in names:
                if name.startswith("skifer."):
                    assert not any(part.startswith("_") for part in name.split(".")), (path, name)


def test_generated_project_passes_authoring_scan(tmp_path):
    project_init.init_project(tmp_path)
    assert scan_project(tmp_path) == []


def test_generated_notebook_keeps_section_5_2_example(tmp_path):
    project_init.init_project(tmp_path)
    original = Path(__file__).parent / "fixtures/plan50/15fa7c1/orders.ipynb"
    def code_cells(path):
        return [cell["source"] for cell in json.loads(path.read_bytes())["cells"]
                if cell["cell_type"] == "code"]

    assert code_cells(tmp_path / "orders.ipynb") == code_cells(original)


@pytest.mark.parametrize("edited", [None, "starter_duckdb.py", "orders.ipynb", "config.yaml"])
@pytest.mark.parametrize("revision", ["15fa7c1", "84e4b6f", "828a3f0"])
def test_refresh_previous_project(tmp_path, monkeypatch, edited, revision):
    # Overlay the exact historical resources that differ from the current kit.
    kit = tmp_path / "old-kit"
    shutil.copytree(project_init.files("skifer.authoring"), kit)
    old_starter = Path(__file__).parent / "fixtures/plan50" / revision
    shutil.copytree(old_starter.parent / "828a3f0", kit / "starter", dirs_exist_ok=True)
    if revision != "828a3f0":
        shutil.copytree(old_starter, kit / "starter", dirs_exist_ok=True)
    root = tmp_path / "project"
    with monkeypatch.context() as patch:
        patch.setattr(project_init, "files", lambda package: kit)
        project_init.init_project(root)

    # Those releases predate the CSV, bronze pipeline and Spark entry point.
    manifest = root / project_init.MANIFEST
    state = json.loads(manifest.read_bytes())
    for name in ("starter_data/orders.csv", "schemas/bronze/orders.yaml", "starter_spark.py"):
        (root / name).unlink()
        del state["sha256"][name]
    (root / "starter_data").rmdir()
    (root / "schemas/bronze").rmdir()
    manifest.write_bytes(project_init._json_bytes(state))

    assert_refresh_result(root, tmp_path, edited)


@pytest.mark.parametrize("edited", [None, "starter_spark.py", "starter_duckdb.py", "orders.ipynb"])
@pytest.mark.parametrize("revision", ["7348958", "9ae4337"])
def test_refresh_dual_provider_project(tmp_path, monkeypatch, edited, revision):
    kit = tmp_path / "old-kit"
    shutil.copytree(project_init.files("skifer.authoring"), kit)
    fixtures = Path(__file__).parent / "fixtures/plan50"
    shutil.copytree(fixtures / "9ae4337", kit / "starter", dirs_exist_ok=True)
    if revision != "9ae4337":
        shutil.copytree(fixtures / revision, kit / "starter", dirs_exist_ok=True)
    root = tmp_path / "project"
    with monkeypatch.context() as patch:
        patch.setattr(project_init, "files", lambda package: kit)
        project_init.init_project(root)
    assert_refresh_result(root, tmp_path, edited)


def assert_refresh_result(root, tmp_path, edited):
    manifest = root / project_init.MANIFEST
    state = json.loads(manifest.read_bytes())
    del state["providers"]  # Historical manifests recorded only resource hashes.
    manifest.write_bytes(project_init._json_bytes(state))
    if edited:
        with (root / edited).open("ab") as output:
            output.write(b"\n")

    before = snapshot(root)
    assert cli(root, "init").returncode == 0
    assert snapshot(root) == before
    result = cli(root, "init", "--update")
    if edited:
        assert result.returncode == 3 and edited in result.stderr
        assert snapshot(root) == before
    else:
        assert result.returncode == 0, result.stderr
        fresh = tmp_path / "fresh"
        project_init.init_project(fresh)
        assert snapshot(root) == snapshot(fresh)


def test_starter_factory_names_missing_connector(tmp_path, monkeypatch):
    project_init.init_project(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setitem(sys.modules, "skifer_duckdb", None)
    with pytest.raises(RuntimeError, match="pip install skifer-duckdb"):
        from starter_duckdb import open_binding

        open_binding()


@pytest.mark.parametrize("dotenv", [False, True])
def test_generated_project_requires_provider(tmp_path, monkeypatch, dotenv):
    from skifer import open_project
    from skifer.services.binding import BindingConfigError

    assert cli(tmp_path, "init").returncode == 0
    if dotenv:
        shutil.copyfile(tmp_path / ".env.template", tmp_path / ".env")
    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    with pytest.raises(BindingConfigError, match="SKIFER_PROVIDER"), open_project(tmp_path):
        pass


@pytest.mark.parametrize("provider", ["duckdb", "spark"])
def test_generated_project_runs_from_a_clean_copy(tmp_path, monkeypatch, request, provider):
    from skifer import open_project

    spark = request.getfixturevalue("spark") if provider == "spark" else None
    original = tmp_path / "original"
    assert cli(tmp_path, "init", str(original)).returncode == 0
    root = tmp_path / "copy"
    shutil.copytree(original, root, ignore=shutil.ignore_patterns(".skifer"))
    assert not (root / ".skifer").exists()
    user = "starter" + uuid4().hex
    (root / ".skifer_user").write_text(f"suffix={user}\n")
    # Outside the home directory, open_project() climbs only within a Git repository.
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    nested = root / "notebooks"
    nested.mkdir()
    monkeypatch.chdir(nested)
    monkeypatch.delenv("SKIFER_RUN_MODE", raising=False)
    monkeypatch.setenv("SKIFER_PROVIDER", provider)
    # An unqualified session view must not stand in for the physical bronze table.
    add_temp_view = spark is not None and not spark.catalog.tableExists("orders")
    if add_temp_view:
        spark.range(1).createTempView("orders")
    try:
        notebook = json.loads((root / "orders.ipynb").read_bytes())
        output = Mock()
        for cell in notebook["cells"]:
            if cell["cell_type"] == "code":
                exec("".join(cell["source"]), {"print": output})
        assert output.call_args.args == ([{"order_id": 1, "amount": 12}],)

        # A second open must reuse the persisted source, even without the CSV.
        (root / "starter_data/orders.csv").unlink()
        layer, table = ("bronze", "orders") if spark else ("main", "orders_input")
        with open_project() as project:
            assert sorted(project.preview(layer, table), key=lambda row: row["order_id"]) == [
                {"order_id": 1, "status": "ACTIVE", "amount": 12},
                {"order_id": 2, "status": "CANCELLED", "amount": 20},
            ]
    finally:
        if add_temp_view:
            spark.catalog.dropTempView("orders")
        if spark:
            for layer in ("bronze", "silver"):
                spark.sql(f"DROP DATABASE IF EXISTS {layer}_{user} CASCADE")
