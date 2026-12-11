"""Plan 44 S02: `skifer knowledge sync|search` — Spark-free, exit codes 0/1/2."""

from __future__ import annotations

from contextlib import closing
import json
import os
import sqlite3
import subprocess
import shutil
import sys
from pathlib import Path

import pytest

from skifer import cli

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def _run(monkeypatch, capsys, *argv):
    monkeypatch.setattr(sys, "argv", ["skifer", *argv])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    captured = capsys.readouterr()
    return exit_info.value.code, captured.out, captured.err


@pytest.fixture
def project(tmp_path, monkeypatch):
    shutil.copytree(EXAMPLES / "03_semantic_and_question" / "semantic_models",
                    tmp_path / "semantic_models")
    monkeypatch.chdir(tmp_path)
    return tmp_path


def test_sync_then_search_finds_the_revenue_metric_on_examples(project, monkeypatch, capsys):
    code, out, _ = _run(monkeypatch, capsys, "knowledge", "sync", "--json")
    assert code == 0
    report = json.loads(out)
    assert report["added"] > 0 and report["unavailable"] == []
    assert (project / ".skifer_knowledge.db").exists()

    code, out, _ = _run(monkeypatch, capsys, "knowledge", "search", "chiffre d'affaires par pays",
                        "--json")
    assert code == 0
    top3 = [hit["node"]["node_id"] for hit in json.loads(out)[:3]]
    assert "metric:sales.orders.total_revenue" in top3

    code, out, _ = _run(monkeypatch, capsys, "knowledge", "sync")
    assert code == 0
    assert "added=0 updated=0" in out and "removed=0" in out

    code, out, _ = _run(monkeypatch, capsys, "knowledge", "search", "revenue", "--kind", "metric",
                        "-k", "1")
    assert code == 0
    assert out.splitlines()[0].split("\t")[1:4] == ["metric", "sales.orders.total_revenue", "certified"]


def test_dry_run_writes_nothing(project, monkeypatch, capsys):
    code, out, _ = _run(monkeypatch, capsys, "knowledge", "sync", "--dry-run")
    assert code == 0 and "(dry run)" in out
    code, out, _ = _run(monkeypatch, capsys, "knowledge", "search", "revenue")
    assert code == 0
    assert out.strip() == "index is empty — run 'skifer knowledge sync'"


def test_search_before_sync_reports_empty_index(project, monkeypatch, capsys):
    code, out, _ = _run(monkeypatch, capsys, "knowledge", "search", "revenue")
    assert (code, out.strip()) == (0, "index is empty — run 'skifer knowledge sync'")
    assert not (project / ".skifer_knowledge.db").exists()


@pytest.mark.parametrize("schema", ["main", "a.b.c", "a b.c"])
def test_malformed_schema_is_a_usage_error(project, monkeypatch, capsys, schema):
    code, _, err = _run(monkeypatch, capsys, "knowledge", "sync", "--schema", schema)
    assert code == 2
    assert "--schema expects CATALOG.SCHEMA" in err


def test_unreachable_store_is_a_technical_error(project, monkeypatch, capsys):
    db = str(project / "missing" / "dir" / "k.db")
    code, _, err = _run(monkeypatch, capsys, "knowledge", "sync", "--db", db)
    assert code == 1
    assert "SqliteKnowledgeStore" in err and "k.db" in err


def test_missing_subcommand_and_bad_kind_are_usage_errors(project, monkeypatch, capsys):
    assert _run(monkeypatch, capsys, "knowledge")[0] == 2
    _run(monkeypatch, capsys, "knowledge", "sync")
    code, _, err = _run(monkeypatch, capsys, "knowledge", "search", "x", "--kind", "view")
    assert code == 2 and "Unknown kinds" in err


@pytest.fixture
def portable_command(project, monkeypatch):
    support = project / "support"
    support.mkdir()
    (support / "sitecustomize.py").write_text("""
import sys
from pathlib import Path
class BlockRuntime:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] == 'pyspark' or fullname == 'skifer.core.core':
            Path('blocked-import').write_text(fullname)
            raise ImportError(fullname)
sys.meta_path.insert(0, BlockRuntime())
""")
    (support / "local_provider.py").write_text("""
from pathlib import Path
from skifer.services.binding import Binding
class Reader:
    def execute_sql_with_metadata(self, sql):
        raise AssertionError(sql)
    def fetch_rows(self, result, limit):
        raise AssertionError(limit)
def create():
    return Binding(Reader(), object(), owned=[lambda: Path('closed').touch()])
""")
    (project / "config.yaml").write_text("""
providers:
  local: {factory: 'local_provider:create', environments: [dev]}
environments:
  dev: {catalog: null}
""")
    monkeypatch.setenv("SKIFER_PROVIDER", "local")
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(support), os.environ.get("PYTHONPATH", "")]))

    def run(*args):
        return subprocess.run([str(Path(sys.executable).with_name("skifer")), *args],
                              capture_output=True, text=True, timeout=30)

    yield run
    assert not (project / "blocked-import").exists()


@pytest.fixture
def portable_cli(portable_command):
    return lambda *args: portable_command("knowledge", *args)


def test_knowledge_sync_models_without_engine(project, portable_cli):
    config = project / "operator.yaml"
    (project / "config.yaml").rename(config)
    result = portable_cli("sync", "--config", str(config), "--json")
    assert result.returncode == 0, result.stderr
    with sqlite3.connect(project / ".skifer_knowledge.db") as db:
        ids = {row[0] for row in db.execute("SELECT node_id FROM knowledge_nodes")}
    assert len(ids) == json.loads(result.stdout)["added"]
    metric = "metric:sales.orders.total_revenue"
    assert metric in ids
    assert (project / "closed").exists()

    result = portable_cli("search", "chiffre d'affaires par pays", "--json")
    assert result.returncode == 0, result.stderr
    assert metric in [hit["node"]["node_id"] for hit in json.loads(result.stdout)[:3]]

    from skifer.candidates.reference import add_reference
    from skifer.candidates.store import SqliteCandidateStore

    with closing(SqliteCandidateStore()) as references:
        add_reference(references, question="total_revenue", family="A",
                      expected={"model_key": "sales.orders", "metric": "total_revenue"})
    result = portable_cli("benchmark", "--config", "bm25", "--json")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["bm25"]["recall@5"] == 1


@pytest.mark.parametrize(("setting", "options", "reason"), [
    ("", ["--schema", "main.sales"], "Unity Catalog service"),
    ("knowledge_domains: [main.sales]", [], "Unity Catalog service"),
    ("knowledge_store: delta", [], "Delta store requires a Spark runtime"),
])
def test_unavailable_service_preserves_store(project, portable_cli, setting, options, reason):
    assert portable_cli("sync").returncode == 0
    config = project / "config.yaml"
    if setting:
        config.write_text(config.read_text().replace("catalog: null", f"catalog: null, {setting}"))
    (project / "closed").unlink()
    store = project / ".skifer_knowledge.db"
    before = store.read_bytes()
    shutil.rmtree(project / "semantic_models")
    result = portable_cli("sync", *options)
    assert result.returncode == 1 and reason in result.stderr
    assert store.read_bytes() == before and (project / "closed").exists()
    result = portable_cli("sync", "--db", "new.db", *options)
    assert result.returncode == 1 and reason in result.stderr
    assert not (project / "new.db").exists()


def test_legacy_config_sync_without_domains(project, portable_cli, monkeypatch):
    monkeypatch.delenv("SKIFER_PROVIDER")
    (project / "config.yaml").write_text("environments: {local: {catalog: null}}")
    result = portable_cli("sync", "--json")
    assert result.returncode == 0, result.stderr
    with sqlite3.connect(project / ".skifer_knowledge.db") as db:
        assert db.execute("SELECT count(*) FROM knowledge_nodes").fetchone()[0] == 6


def test_legacy_schema_sync_indexes_catalog_table_in_delta(project, monkeypatch, capsys):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from skifer.knowledge.store import default_knowledge_store
    from skifer.services import execution
    from tests.fakes.fake_backend import FakeBackend

    config = project / "config.yaml"
    config.write_text("environments: {prod: {catalog: main}}")
    backend = FakeBackend({"main.gold.shipments": [{"tracking": "abc"}]})
    runtime = Mock(backend=backend, db="main", is_local=False, env="PROD")
    runtime.context = SimpleNamespace(env_config=lambda: {"catalog": "main"})
    create = Mock(return_value=runtime)
    monkeypatch.setattr(execution, "_default_engine_factory", create)
    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    code, _, err = _run(monkeypatch, capsys, "knowledge", "sync", "--schema", "main.gold")
    assert code == 0, err
    create.assert_called_once_with(str(config), None)
    ids = {node.node_id for node in default_knowledge_store(runtime).list_nodes()}
    assert {"table:main.gold.shipments", "column:main.gold.shipments.tracking"} <= ids
    assert not (project / ".skifer_knowledge.db").exists()

def test_explicit_legacy_knowledge_project_from_another_directory(project, portable_cli, monkeypatch):
    monkeypatch.delenv("SKIFER_PROVIDER")
    config = project / "operator.yaml"
    config.write_text("environments: {local: {catalog: null}}")
    caller = project / "elsewhere"
    caller.mkdir()
    monkeypatch.chdir(caller)
    result = portable_cli("sync", "--config", str(config), "--json")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["added"] == 6
    with sqlite3.connect(project / ".skifer_knowledge.db") as db:
        assert db.execute("SELECT count(*) FROM knowledge_nodes WHERE node_id = ?",
                          ("metric:sales.orders.total_revenue",)).fetchone() == (1,)
    assert not (caller / ".skifer_knowledge.db").exists()
