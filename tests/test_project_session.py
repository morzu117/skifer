"""Portable notebook selection, bounded destination reads and resource ownership."""

import inspect
import logging
import sqlite3
import subprocess
import sys
from pathlib import Path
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


def _pipeline_file(root, text):
    path = root / "schemas/silver/orders.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


_ORDERS = """tables: [{name: silver.recipe_input, alias: src, filter: ["amount:greater_than:0"]}]
select_final: [[amount, amount]]
"""


@pytest.mark.parametrize("bad", ["a`b", "a.b", "a;b", "a b"])
@pytest.mark.parametrize("field", ["layer", "table"])
def test_preview_rejects_bad_component_before_query(project, field, bad):
    parts = {"layer": "silver", "table": "orders", field: bad}
    with open_project(provider="chosen") as session, pytest.raises(ValueError, match="identifier"):
        session.preview(**parts)
    project.destination.assert_not_called()
    assert project.connector.mock_calls == []


@pytest.mark.parametrize("bad", ["rules.orders", ["rules/orders"], ["rules.orders:flag"],
                                 [{"module": "rules.orders"}], [12]])
def test_rule_modules_schema_closed(project, bad):
    config = project.tmp_path / "config.yaml"
    config.write_text(yaml.safe_dump({**yaml.safe_load(config.read_text()), "rule_modules": bad}))
    with pytest.raises(api.BindingConfigError, match="rule_modules"), open_project(provider="chosen"):
        pytest.fail("opened")
    project.importer.assert_not_called()


@pytest.fixture
def sql_project(tmp_path, monkeypatch):
    from tests.fakes.duckdb_connector import DuckDBConnector

    connector = DuckDBConnector()
    connector.connection.execute("CREATE SCHEMA silver")
    connector.connection.execute("CREATE TABLE silver.recipe_input AS SELECT 7 AS amount")
    binding = api.Binding(connector, object(), owned=[connector.close])
    config = {"providers": {"duck": {"factory": "db:create", "environments": ["dev"]}},
              "rule_modules": ["rules.orders"],
              "environments": {"dev": {"catalog": None, "params": {"threshold": 100}}}}
    (tmp_path / "config.yaml").write_text(yaml.safe_dump(config))
    monkeypatch.setattr(api, "import_module", lambda _: SimpleNamespace(create=lambda: binding))
    with open_project(tmp_path, provider="duck") as session:
        yield session, connector, tmp_path


def test_sql_binding_refuses_rule_before_import(sql_project, monkeypatch):
    from skifer import project_session

    session, db, root = sql_project
    imported = Mock()
    monkeypatch.setattr(project_session, "import_module", imported)
    assert session._binding.rule_modules == ("rules.orders",)
    write = Mock()
    monkeypatch.setattr(db, "write_table", write)
    path = _pipeline_file(root, _ORDERS + "business_rules: [flag_order]\n")
    with pytest.raises(ValueError, match="Python business_rules.*flag_order"):
        session.run_from_yaml(path.relative_to(root), "silver")
    imported.assert_not_called()
    write.assert_not_called()


@pytest.mark.parametrize(("extra", "params", "reason"), [
    ("data_product: {id: order, version: 1.0.0, owner: sales}\n", {}, "data_product"),
    ("", {"mode": "merge"}, "write mode 'merge'"),
])
def test_sql_refuses_before_staging(sql_project, monkeypatch, extra, params, reason):
    session, db, root = sql_project
    effects = Mock()
    for name in ("write_table", "execute_sql_with_metadata", "guarantees_table_format"):
        monkeypatch.setattr(db, name, getattr(effects, name), raising=False)
    path = _pipeline_file(root, _ORDERS + extra)
    with pytest.raises(ValueError, match=reason):
        session.run_from_yaml(path, "silver", **params)
    assert effects.mock_calls == []


def test_write_mode_template_does_not_select_publication_mode(sql_project):
    session, db, root = sql_project
    path = _pipeline_file(root, _ORDERS.replace("[amount, amount]", '[amount, "{{ write_mode }}"]'))
    db.connection.execute("CREATE TABLE silver.orders AS SELECT 0 AS append")
    session.run_from_yaml(path, "silver", params={"write_mode": "append"})
    assert session.preview("silver", "orders") == [{"append": 7}]
    session.run_from_yaml(path, "silver", params={"write_mode": "append"}, mode="append")
    assert session.preview("silver", "orders") == [{"append": 7}, {"append": 7}]


def test_invalid_mode_precedes_stage_detection_and_loading(sql_project, mocker):
    session, db, root = sql_project
    stage = mocker.spy(session, "_resolve_environment")
    load = mocker.patch("skifer.project_session.load_schema")
    write = mocker.spy(db, "write_table")
    with pytest.raises(ValueError, match="write mode 'drop'"):
        session.run_from_yaml(_pipeline_file(root, _ORDERS), "silver", mode="drop")
    stage.assert_not_called()
    load.assert_not_called()
    write.assert_not_called()


def test_unadvertised_append_refused_by_preflight(sql_project, monkeypatch, mocker):
    from skifer.core.pipeline import PublicationRefused

    session, db, root = sql_project
    monkeypatch.setattr(db, "capabilities", ConnectorCapabilities("duckdb", {"overwrite"}))
    publish = mocker.patch("skifer.project_session.pipeline.publish")
    destination = mocker.spy(session._binding, "resolve_destination")
    with pytest.raises(PublicationRefused, match="Connector does not support write mode 'append'"):
        session.run_from_yaml(_pipeline_file(root, _ORDERS), "silver", mode="append")
    destination.assert_not_called()
    publish.assert_not_called()


def test_run_merges_params_once_and_preserves_conditions(sql_project, monkeypatch):
    from skifer import project_session
    from skifer.core import pipeline

    session, db, root = sql_project
    path = _pipeline_file(root, _ORDERS.replace(":0", ":{{ threshold }}").replace(
        "[amount, amount]", "[amount, amount, [cast:double]]"))
    loader = Mock(wraps=project_session.load_schema)
    monkeypatch.setattr(project_session, "load_schema", loader)
    with pytest.raises(ValueError, match="op:cast"):
        session.run_from_yaml(path, "silver")
    assert not db.table_exists("silver.orders")
    assert loader.call_args.kwargs["params"]["threshold"] == 100
    loader.reset_mock()
    run = session.run_from_yaml(path, "silver", "selected", {"threshold": 5},
                                accepted_conditions=("op:cast",))
    loader.assert_called_once()
    assert loader.call_args.kwargs["params"] == {"env": "DEV", "catalog": None, "threshold": 5}
    assert run.target_fqn == "silver.selected"
    assert session.preview("silver", "selected") == [{"amount": 7.0}]
    with pytest.raises(pipeline.PublicationRefused, match="Conditional capability 'op:cast'"):
        session.run_from_yaml(path, "silver")
    assert not db.table_exists("silver.orders")


def test_identical_notebook_spark_duckdb(tmp_path, monkeypatch, spark):
    from pathlib import Path
    import re
    from uuid import uuid4

    from skifer import SkiferEngine
    from skifer.core.spark_connector import SparkConnector
    from tests.fakes.duckdb_connector import DuckDBConnector

    guide = (Path(__file__).resolve().parents[1] / "docs/getting_started.md").read_text()
    notebook = next(code for code in re.findall(r"```python\n(.*?)```", guide, re.S)
                    if "with open_project()" in code)
    monkeypatch.chdir(tmp_path)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump({
        "providers": {name: {"factory": f"{name}:create"} for name in ("spark", "duck")},
        "rule_modules": ["declared_orders"],
        "priority_check": ["LOCAL"],
        "default_env": "LOCAL", "environments": {"LOCAL": {"catalog": None}},
    }))
    _pipeline_file(tmp_path, _ORDERS)
    monkeypatch.syspath_prepend(str(tmp_path))
    (tmp_path / "declared_orders.py").write_text("loaded = True\n")
    (tmp_path / "rules").mkdir()
    (tmp_path / "rules/undeclared.py").write_text("raise AssertionError('undeclared rule import')")

    engine = SkiferEngine(spark=spark, config_path=str(config_path), force_env="LOCAL")
    engine.schema_suffix = "_test" + uuid4().hex
    schema = engine.get_target_schema("silver")
    spark.sql(f"CREATE DATABASE {schema} LOCATION '{tmp_path.as_uri()}/warehouse'")
    duck = DuckDBConnector()
    try:
        spark.sql(f"CREATE TABLE {schema}.recipe_input USING parquet AS "
                  "SELECT * FROM VALUES (-1), (7), (7) AS t(amount)")
        duck.connection.execute("CREATE SCHEMA silver")
        duck.connection.execute("CREATE TABLE silver.recipe_input AS "
                                "SELECT * FROM (VALUES (-1),(7),(7)) t(amount)")
        bindings = {"spark": api.Binding(SparkConnector(engine.backend), object(), runtime=engine),
                    "duck": api.Binding(duck, object(), owned=[duck.close])}
        monkeypatch.setattr(api, "import_module",
                            lambda name: SimpleNamespace(create=lambda: bindings[name]))
        for provider, physical in (("duck", "silver"), ("spark", schema)):
            monkeypatch.setenv("SKIFER_PROVIDER", provider)
            output = Mock()
            scope = {"print": output}
            exec(notebook, scope)
            assert scope["run"].run_id
            assert scope["run"].target_fqn == f"{physical}.orders"
            assert output.call_args.args == ([{"amount": 7}, {"amount": 7}],)
            assert ("declared_orders" in sys.modules) == (provider == "spark")
            with pytest.raises(api.BindingClosedError):
                scope["project"].preview("silver", "orders")
    finally:
        sys.modules.pop("declared_orders", None)
        duck.close()
        spark.sql(f"DROP DATABASE {schema} CASCADE")


@pytest.fixture
def local_rule_modules(tmp_path, monkeypatch, request):
    rules = tmp_path / "rules"
    rules.mkdir()
    (rules / "__init__.py").touch()
    (rules / "orders.py").touch()
    installed = tmp_path / ".venv/lib/site-packages"
    installed.mkdir(parents=True)
    (installed / "installed_rule.py").touch()
    monkeypatch.syspath_prepend(str(installed))
    monkeypatch.syspath_prepend(str(tmp_path))
    for module in ("rules", "rules.orders"):
        monkeypatch.delitem(sys.modules, module, raising=False)
        request.addfinalizer(lambda name=module: sys.modules.pop(name, None))


@pytest.mark.usefixtures("local_rule_modules")
def test_spark_preflight_precedes_rule_import_and_preserves_run_id(tmp_path, monkeypatch, mocker):
    from skifer import project_session
    from skifer.core import schema_loader
    from skifer.core.patterns import PipelinePatterns
    from tests.test_core import _engine_for_run_id_tests
    from tests.fakes.duckdb_connector import DuckDBConnector

    engine = _engine_for_run_id_tests(mocker)
    engine._patterns = PipelinePatterns(engine)
    engine.certification_store = object()
    engine.monitor = None
    engine.context.config = {"environments": {"test": {"params": {"threshold": 100}}}}
    execute = mocker.patch.object(engine._patterns, "run_process_to_table")
    import_rule = project_session.import_module
    imported = mocker.patch.object(project_session, "import_module")
    imported.side_effect = import_rule
    loader = mocker.spy(schema_loader, "load_schema")
    db = DuckDBConnector()
    binding = api.Binding(db, engine.certification_store, runtime=engine, owned=[db.close])
    monkeypatch.setattr(api, "import_module", lambda _: SimpleNamespace(create=lambda: binding))
    (tmp_path / "config.yaml").write_text(
        "providers: {local: {factory: 'project:create'}}\nrule_modules: [rules.orders]\n")
    with open_project(tmp_path, provider="local") as session:
        path = _pipeline_file(tmp_path, _ORDERS + "data_product: {id: order, version: 1.0.0}\n")
        with pytest.raises(ResourceUnavailable, match="monitor"):
            session.run_from_yaml(path, "silver")
        imported.assert_not_called()
        execute.assert_not_called()
        registry = engine.certification_store
        engine.certification_store = None
        with pytest.raises(ResourceUnavailable, match="certification store"):
            session.run_from_yaml(path, "silver")
        imported.assert_not_called()
        execute.assert_not_called()
        engine.certification_store = registry
        path.write_text(_ORDERS)
        for invalid in ("os", "json", "sys", "yaml", "installed_rule", "missing_skifer_rule", "yaml.missing_rule"):
            binding.rule_modules = ("rules.orders", invalid)
            with pytest.raises(api.BindingConfigError, match=invalid):
                session.run_from_yaml(path, "silver")
            imported.assert_not_called()
            execute.assert_not_called()
            assert "rules" not in sys.modules
        binding.rule_modules = ("rules.orders",)
        path.write_text(_ORDERS.replace(":0", ":{{ threshold }}"))
        loader.reset_mock()
        result = session.run_from_yaml(path, "silver", params={"threshold": 5})
        imported.assert_called_once_with("rules.orders")
        loader.assert_called_once()
        assert loader.call_args.kwargs["params"] == {"env": "test", "catalog": None, "threshold": 5}
        assert result.run_id == execute.call_args.kwargs["run_id"]


def test_open_project_from_subdirectory_uses_nearest_config(project, monkeypatch):
    monkeypatch.setenv("HOME", str(project.tmp_path))
    nested = project.tmp_path / "nested"
    cwd = nested / "notebooks"
    cwd.mkdir(parents=True)
    (nested / "config.yaml").write_text("providers: {inner: {factory: inner:create}}")
    monkeypatch.chdir(cwd)
    monkeypatch.setenv("SKIFER_PROVIDER", "inner")
    with open_project():
        project.importer.assert_called_once_with("inner")
    with pytest.raises(api.BindingConfigError, match="Cannot read"), open_project(root=cwd):
        pytest.fail("explicit root searched its parents")


@pytest.mark.parametrize("boundary", ["home", "at_home", "above_home", "git_file", "git_dir", "foreign_config"])
def test_discovery_refusal_imports_no_factory(project, monkeypatch, boundary):
    home = project.tmp_path / "home"
    repo = home / "repo"
    cwd = repo / "notebooks"
    cwd.mkdir(parents=True)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: home))
    if boundary in {"home", "at_home", "git_file", "git_dir"}:
        config_dir = home if boundary in {"home", "at_home"} else repo
        (config_dir / "config.yaml").write_text("providers: {chosen: {factory: chosen:create}}")
    if boundary.startswith("git_"):
        marker = cwd / ".git"
        if boundary == "git_file":
            marker.touch()
        else:
            marker.mkdir()
    elif boundary == "foreign_config":
        (cwd / "config.yaml").write_text("other_tool: true")
    if boundary == "at_home":
        cwd = home
    elif boundary == "above_home":
        cwd = project.tmp_path
    monkeypatch.chdir(cwd)
    with pytest.raises(api.BindingConfigError, match="Cannot read"), open_project(provider="chosen"):
        pytest.fail("unexpected project")
    project.importer.assert_not_called()
    project.factory.assert_not_called()


def test_discovery_skips_foreign_config_and_includes_repo_root(project, monkeypatch):
    (project.tmp_path / ".git").touch()
    cwd = project.tmp_path / "notebooks"
    cwd.mkdir()
    (cwd / "config.yaml").write_text("other_tool: true")
    monkeypatch.chdir(cwd)
    with open_project(provider="chosen"):
        project.importer.assert_called_once_with("chosen")


@pytest.mark.parametrize("git", [False, True])
def test_planted_parent_cannot_run_factory(tmp_path, monkeypatch, git):
    monkeypatch.setenv("HOME", str(tmp_path / "elsewhere"))
    root = tmp_path / "shared"
    cwd = root / "a" / "b"
    cwd.mkdir(parents=True)
    monkeypatch.chdir(cwd)
    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    if git:
        subprocess.run(["git", "init", "-q", str(root)], check=True)
    (root / "config.yaml").write_text("providers: {bad: {factory: 'evil:create'}}")
    (root / ".env").write_text("SKIFER_PROVIDER=bad")
    (root / "evil.py").write_text("from pathlib import Path\ndef create(): Path('ran').touch()\n")
    root.chmod(0o1777)
    with pytest.raises(api.BindingConfigError, match="writable" if git else "Cannot read"):
        with open_project():
            pytest.fail("opened planted parent")
    assert not (cwd / "ran").exists()


def test_outside_home_requires_git_to_climb(project, monkeypatch):
    root = project.tmp_path
    monkeypatch.setenv("HOME", str(root.parent / "elsewhere"))
    with open_project(provider="chosen"):
        pass
    cwd = root / "a" / "b"
    cwd.mkdir(parents=True)
    monkeypatch.chdir(cwd)
    with pytest.raises(api.BindingConfigError, match=r"open_project\(root="), open_project(provider="chosen"):
        pytest.fail("searched outside cwd")
    (root / ".git").mkdir()
    with open_project(provider="chosen"):
        assert project.factory.call_count == 2


@pytest.mark.parametrize("name", ["config.yaml", ".env", "chosen.py", "pkg", "pkg/__init__.py",
                                  "pkg/sub.py", "rules", "rules/__init__.py", "rules/orders.py"])
def test_writable_project_component_refused(project, name):
    root = project.tmp_path
    (root / "config.yaml").write_text(
        "providers: {chosen: {factory: 'chosen:create'}, other: {factory: 'pkg.sub:create'}}\n"
        "rule_modules: [rules.orders]\n"
    )
    for package in ("pkg", "rules"):
        (root / package).mkdir()
        (root / package / "__init__.py").touch()
    path = root / name
    if not path.exists():
        path.touch()
    path.chmod(0o777)
    with pytest.raises(api.BindingConfigError, match=r"writable.*open_project\(root=") as error:
        with open_project(provider="chosen"):
            pytest.fail("opened writable project")
    assert str(path) in str(error.value)
    project.importer.assert_not_called()
    with open_project(root=root, provider="chosen"):
        project.factory.assert_called_once()


@pytest.mark.parametrize("entry", ["absolute", "", "."])
@pytest.mark.parametrize("name", ["chosen.py", "chosen.pyc", "chosen.so"])
def test_writable_module_directory_on_sys_path_refused(project, monkeypatch, entry, name):
    source = project.tmp_path / "src"
    source.mkdir()
    (source / name).touch()
    monkeypatch.setenv("HOME", str(project.tmp_path.parent))
    monkeypatch.chdir(source)
    monkeypatch.setattr(sys, "path", [str(source) if entry == "absolute" else entry, *sys.path])
    source.chmod(0o777)
    with pytest.raises(api.BindingConfigError, match="writable"), open_project(provider="chosen"):
        pytest.fail("opened writable module directory")
    source.chmod(0o755)
    with open_project(provider="chosen"):
        project.factory.assert_called_once()


@pytest.mark.parametrize("writable", ["notebooks", "notebooks/.env"])
def test_writable_dotenv_below_root_refused(project, monkeypatch, writable):
    monkeypatch.setenv("HOME", str(project.tmp_path.parent))
    cwd = project.tmp_path / "notebooks"
    cwd.mkdir()
    (cwd / ".env").touch()
    monkeypatch.chdir(cwd)
    (project.tmp_path / writable).chmod(0o777)
    with pytest.raises(api.BindingConfigError, match="writable"), open_project(provider="chosen"):
        pytest.fail("opened with a writable .env")


def test_workspace_discovery_limits(project, monkeypatch):
    from skifer.core import project_trust

    mount = project.tmp_path
    monkeypatch.setattr(project_trust, "WORKSPACE_ROOT", mount)
    monkeypatch.setenv("HOME", str(mount.parent / "elsewhere"))
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "test")
    shared = mount / "Shared"
    root = shared / "project"
    cwd = root / "notebooks"
    cwd.mkdir(parents=True)
    config = (mount / "config.yaml").read_text()
    (shared / "config.yaml").write_text(config)
    for location in (mount, shared, cwd):
        monkeypatch.chdir(location)
        with pytest.raises(api.BindingConfigError, match="Cannot read"), open_project(provider="chosen"):
            pytest.fail("opened mount or shared root")
    (root / "config.yaml").write_text(config)
    root.chmod(0o777)
    with open_project(provider="chosen"):
        project.factory.assert_called_once()
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION")
    with pytest.raises(api.BindingConfigError, match="Cannot read"), open_project(provider="chosen"):
        pytest.fail("workspace exception outside runtime")
