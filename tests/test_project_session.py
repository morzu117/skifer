"""Portable notebook selection, bounded destination reads and resource ownership."""

import inspect
import logging
import sqlite3
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

from skifer import open_project, setup_notebook
from skifer.core.connector import ConnectorCapabilities, ExecutionResult
from skifer.services import binding as api
from skifer.services.context import HARD_MAX_QUERY_ROWS, ResourceUnavailable


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SKIFER_PROVIDER", "test")
    monkeypatch.delenv("SKIFER_PROVIDER")
    providers = {
        key: {"factory": f"{key}:create", "environments": stages}
        for key, stages in (("chosen", ["qa", "dev"]), ("other", ["prod"]))
    }
    config = {"providers": providers, "priority_check": ["prod", "dev", "qa"],
              "environments": {stage: {"catalog": stage} for stage in ("dev", "qa", "prod")}}
    (tmp_path / "config.yaml").write_text(yaml.safe_dump(config))
    conn = sqlite3.connect(":memory:")
    conn.execute("ATTACH ':memory:' AS silver_sandbox")
    conn.execute("CREATE TABLE silver_sandbox.orders (id int)")
    conn.executemany("INSERT INTO silver_sandbox.orders VALUES (?)", [(i,) for i in range(25)])
    connector = Mock(spec=["execute_sql_with_metadata", "fetch_rows", "capabilities",
                           "check_catalog_access", "resolve_fqn", "columns", "table_exists"])
    connector.fetch_rows = Mock()
    connector.execute_sql_with_metadata = Mock()
    connector.capabilities = ConnectorCapabilities("databricks", set())
    connector.execute_sql_with_metadata.side_effect = lambda sql: ExecutionResult(conn.execute(sql))

    def fetch(cursor, limit):
        try:
            return [dict(zip([c[0] for c in cursor.description], row))
                    for row in cursor.fetchmany(limit)]
        finally:
            cursor.close()

    connector.fetch_rows.side_effect = fetch
    connector.check_catalog_access.side_effect = lambda catalog: catalog == "qa"
    destination = Mock(side_effect=lambda layer, table: f"{layer}_sandbox.{table}")
    release = Mock()
    factory = Mock(side_effect=lambda: api.Binding(connector, object(), owned=[release],
                                                   resolve_destination=destination))
    importer = Mock(return_value=SimpleNamespace(create=factory))
    legacy = Mock(side_effect=AssertionError("unexpected Spark startup"))
    monkeypatch.setattr(api, "import_module", importer)
    monkeypatch.setattr(api, "_legacy_binding", legacy)
    yield SimpleNamespace(tmp_path=tmp_path, conn=conn, connector=connector, importer=importer,
                          factory=factory, release=release, destination=destination)
    legacy.assert_not_called()
    conn.close()


def test_preview_reads_sandbox_target_with_limit(project):
    with open_project(provider="chosen") as session:
        assert len(session.preview("silver", "orders")) == 20
        assert session.preview("silver", "orders", 2) == [{"id": 0}, {"id": 1}]
    project.destination.assert_called_with("silver", "orders")
    project.connector.execute_sql_with_metadata.assert_called_with(
        "SELECT * FROM `silver_sandbox`.`orders` LIMIT 2")
    assert project.connector.fetch_rows.call_args.args[1] == 2


@pytest.mark.parametrize("limit", [True, 1.5, "1", 0, -1, HARD_MAX_QUERY_ROWS + 1])
def test_bad_limit_has_no_effect(project, limit):
    with open_project(provider="chosen") as session, pytest.raises(ValueError, match="limit"):
        session.preview("silver", "orders", limit)
    project.destination.assert_not_called()
    assert project.connector.mock_calls == []


def test_preview_refuses_missing_rows_contract(project, monkeypatch):
    monkeypatch.setattr(api.Binding, "rows", property(lambda self: None))
    with open_project(provider="chosen") as session, pytest.raises(ResourceUnavailable, match="RowsContract"):
        session.preview("silver", "orders")
    project.destination.assert_not_called()
    assert project.connector.mock_calls == []


def test_explicit_provider_triggers_no_probe(project, monkeypatch):
    monkeypatch.setenv("SKIFER_PROVIDER", "other")
    spark = Mock(side_effect=AssertionError("unexpected Spark session"))
    monkeypatch.setitem(sys.modules, "skifer.spark_factory", SimpleNamespace(get_spark_session=spark))
    with open_project(provider="chosen"):
        spark.assert_not_called()
        project.importer.assert_called_once_with("chosen")
        project.factory.assert_called_once_with()
        assert project.connector.mock_calls == []


def test_stage_detection_stays_in_selected_provider(project):
    with open_project(provider="chosen") as session:
        assert session.env == session.env == "QA"
    assert [call.args for call in project.connector.check_catalog_access.call_args_list] == [
        ("dev",), ("qa",)]


def test_unreachable_provider_stage_refuses_before_preview(project):
    project.connector.check_catalog_access.side_effect = lambda _: False
    with open_project(provider="chosen") as session, pytest.raises(api.BindingConfigError, match="stage"):
        session.preview("silver", "orders")
    project.destination.assert_not_called()
    project.connector.execute_sql_with_metadata.assert_not_called()
    project.release.assert_called_once_with()


def test_provider_read_from_uncommitted_dotenv(project):
    subprocess.run(["git", "init", "-q"], check=True)
    (project.tmp_path / ".env").write_text("SKIFER_PROVIDER=chosen\n")
    with open_project():
        project.importer.assert_called_once_with("chosen")


@pytest.mark.parametrize("symlink", [False, True])
def test_tracked_dotenv_fails_before_connection(project, symlink):
    subprocess.run(["git", "init", "-q"], check=True)
    env_file = project.tmp_path / ("tracked-settings" if symlink else ".env")
    env_file.write_text("SKIFER_PROVIDER=chosen\n")
    subprocess.run(["git", "add", "-f", env_file.name], check=True)
    if symlink:
        (project.tmp_path / ".env").symlink_to(env_file.name)
    with pytest.raises(api.BindingConfigError, match="untracked"), open_project():
        pytest.fail("opened")
    project.importer.assert_not_called()
    project.factory.assert_not_called()


def test_process_env_wins_over_dotenv(project, monkeypatch):
    (project.tmp_path / ".env").write_text("SKIFER_PROVIDER=other\n")
    monkeypatch.setenv("SKIFER_PROVIDER", "chosen")
    with open_project():
        project.importer.assert_called_once_with("chosen")


def test_unknown_provider_fails_before_connection(project):
    with pytest.raises(api.BindingConfigError, match="Unknown provider"), open_project(provider="absent"):
        pytest.fail("opened")
    project.importer.assert_not_called()
    project.factory.assert_not_called()


def test_missing_provider_names_the_variable(project):
    with pytest.raises(api.BindingConfigError, match="SKIFER_PROVIDER"), open_project():
        pytest.fail("opened")
    project.importer.assert_not_called()
    project.factory.assert_not_called()


def test_legacy_config_without_providers_still_runs(tmp_path, monkeypatch):
    from skifer.services import execution

    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    (tmp_path / "config.yaml").write_text("environments: {LOCAL: {catalog: null}}\n")
    engine = Mock(env="LOCAL", db=None, _spark_mode="provided")
    create = Mock(return_value=engine)
    monkeypatch.setattr(execution, "_default_engine_factory", create)
    with open_project(tmp_path) as session:
        assert session.env == "LOCAL"
    create.assert_called_once_with(str(tmp_path / "config.yaml"), None)
    engine.spark.stop.assert_not_called()


def test_close_preserves_borrowed_connection(project):
    with pytest.raises(LookupError), open_project(provider="chosen") as session:
        raise LookupError("notebook cell failed")
    project.release.assert_called_once_with()
    with pytest.raises(api.BindingClosedError):
        session.preview("silver", "orders")
    project.destination.assert_not_called()
    assert project.conn.execute("SELECT 1").fetchone() == (1,)


def test_setup_notebook_legacy_signature(tmp_path, monkeypatch):
    from skifer import utils

    assert setup_notebook is utils.setup_notebook
    params = inspect.signature(setup_notebook).parameters
    assert list(params) == ["extra_paths", "log_level"]
    assert params["extra_paths"].kind == inspect.Parameter.VAR_POSITIONAL
    assert params["log_level"].kind == inspect.Parameter.KEYWORD_ONLY
    assert params["log_level"].default == logging.INFO
    (tmp_path / "config.yaml").touch()
    sub = tmp_path / "notebooks"
    sub.mkdir()
    monkeypatch.chdir(sub)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    configure = Mock()
    monkeypatch.setattr(utils, "configure_logging", configure)
    assert setup_notebook("rules") == str(tmp_path)
    assert sys.path[0] == str(tmp_path / "rules")
    configure.assert_called_once_with(level=logging.INFO)


def test_open_project_lazy_export_does_not_import_pyspark():
    subprocess.run([sys.executable, "-c",
                    "import sys, skifer; assert 'skifer.project_session' not in sys.modules; "
                    "assert callable(skifer.open_project); assert 'pyspark' not in sys.modules"],
                   check=True)
