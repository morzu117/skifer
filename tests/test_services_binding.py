"""Operator selection and lifetime of non-HTTP bindings."""

from functools import partial
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import yaml

from skifer import open_project
from skifer.services import binding as api
from skifer.core.connector import ExecutionContract, RowsContract


def config(root, providers):
    (root / "config.yaml").write_text(yaml.safe_dump({"providers": providers}))


@pytest.fixture
def factory(monkeypatch):
    connector = Mock(
        execute_sql_with_metadata=Mock(), fetch_rows=Mock(), resolve_fqn=Mock()
    )
    store = Mock()
    create = Mock(side_effect=lambda **opts: api.Binding(connector, store))
    module = SimpleNamespace(Provider=SimpleNamespace(open=create))
    importer = Mock(return_value=module)
    monkeypatch.setattr(api, "import_module", importer)
    legacy = Mock(side_effect=AssertionError("unexpected Spark startup"))
    monkeypatch.setattr(api, "_legacy_binding", legacy)
    yield importer, create, connector
    legacy.assert_not_called()


SPEC = {
    "factory": "operator_pkg:Provider.open",
    "options": {"schema": "silver"},
    "environments": ["dev", "prod"],
}


def test_unknown_provider_lists_declared_providers(tmp_path, monkeypatch):
    monkeypatch.setenv("SKIFER_PROVIDER", "missing")
    path = tmp_path / "config.yaml"
    providers = {"spark": SPEC, "duckdb": dict(SPEC, options={"token": "x"})}
    path.write_text(yaml.safe_dump({"providers": providers}, sort_keys=False))
    with pytest.raises(api.BindingConfigError) as error, open_project(tmp_path):
        pass
    assert str(error.value) == "Supply provider credentials through the environment."

    providers["duckdb"] = dict(SPEC, options={"schema": "private-marker"})
    path.write_text(yaml.safe_dump({"providers": providers}, sort_keys=False))
    with pytest.raises(api.BindingConfigError) as error, open_project(tmp_path):
        pass
    assert str(error.value) == (
        "Unknown provider key. Select a configured provider with SKIFER_PROVIDER. "
        "Declared providers: duckdb, spark."
    )


def test_explicit_selection_without_probe(tmp_path, factory):
    importer, create, connector = factory
    config(tmp_path, {"local": SPEC})
    binding = api.open_binding(
        tmp_path, provider="local", environ={"SKIFER_PROVIDER": "other"}
    )
    importer.assert_called_once_with("operator_pkg")
    create.assert_called_once_with(schema="silver")
    assert connector.mock_calls == []
    assert binding.runtime is None
    assert isinstance(binding.execution, ExecutionContract)
    assert isinstance(binding.rows, RowsContract)
    binding.resolve_destination("silver", "orders")
    connector.resolve_fqn.assert_called_once_with("silver.orders")


@pytest.mark.parametrize("env_value", [None, "process"])
def test_process_and_project_dotenv(tmp_path, monkeypatch, factory, env_value):
    # load_dotenv is intentionally non-overriding. Restore its process write after the test.
    monkeypatch.setenv("SKIFER_PROVIDER", "temporary")
    monkeypatch.delenv("SKIFER_PROVIDER")
    (tmp_path / ".env").write_text("SKIFER_PROVIDER=file\n")
    if env_value:
        monkeypatch.setenv("SKIFER_PROVIDER", env_value)
    config(
        tmp_path,
        {key: dict(SPEC, options={"source": key}) for key in ["file", "process"]},
    )
    api.open_binding(tmp_path)
    factory[1].assert_called_once_with(source=env_value or "file")


def test_tracked_dotenv_cannot_select_code(tmp_path, factory, monkeypatch):
    config(tmp_path, {"local": SPEC})
    monkeypatch.delenv("SKIFER_PROVIDER", raising=False)
    (tmp_path / ".env").write_text("SKIFER_PROVIDER=local\n")
    subprocess.run(["git", "init", "--quiet", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "add", "-f", ".env"], check=True)
    with pytest.raises(api.BindingConfigError, match="untracked"):
        api.open_binding(tmp_path)
    factory[0].assert_not_called()
    factory[1].assert_not_called()


@pytest.mark.parametrize(
    ("spec", "selection"),
    [
        (SPEC, "unknown"),
        (SPEC, None),
        (SPEC, "operator_pkg:Provider.open"),
        (dict(SPEC, factory="operator_pkg.open"), "local"),
        (dict(SPEC, unexpected=True), "local"),
        (dict(SPEC, environments="dev"), "local"),
        (dict(SPEC, options=[]), "local"),
    ],
)
def test_config_refused_before_import(tmp_path, factory, spec, selection):
    config(tmp_path, {"local": spec})
    with pytest.raises(api.BindingConfigError):
        api.open_binding(tmp_path, provider=selection, environ={})
    importer, create, connector = factory
    importer.assert_not_called()
    create.assert_not_called()
    assert connector.mock_calls == []


@pytest.mark.parametrize("name", ["token", "PASSWORD", "client_secret", "api_key"])
def test_options_never_carry_credentials(tmp_path, factory, name):
    config(tmp_path, {"local": dict(SPEC, options={"nested": [{name: "test-marker"}]})})
    with pytest.raises(api.BindingConfigError, match="environment") as error:
        api.open_binding(tmp_path, provider="local", environ={})
    assert "test-marker" not in str(error.value)
    factory[0].assert_not_called()
    assert factory[2].mock_calls == []


def test_request_cannot_supply_a_factory_or_redirect_startup(tmp_path, factory):
    config(tmp_path, {"local": SPEC})
    for request in (
        {"factory": SPEC["factory"]},
        {"config_path": "other/config.yaml"},
        {"params": {"provider": "local"}},
    ):
        with pytest.raises(TypeError):
            api.open_binding(tmp_path, **request)
    with pytest.raises(api.BindingConfigError):
        api.open_binding(tmp_path, provider="somewhere_else:build", environ={})
    factory[0].assert_not_called()


@pytest.mark.parametrize("missing", ["module", "attribute", "callable"])
def test_unavailable_target_has_no_fallback(tmp_path, factory, missing):
    importer, create, connector = factory
    if missing == "module":
        importer.side_effect = ModuleNotFoundError
    elif missing == "attribute":
        importer.return_value = object()
    else:
        importer.return_value.Provider.open = 0
    config(tmp_path, {"local": SPEC})
    with pytest.raises(api.BindingFactoryError):
        api.open_binding(tmp_path, provider="local", environ={})
    create.assert_not_called()
    assert connector.mock_calls == []


def test_close_revokes_retained_operations_and_only_closes_owned_resources():
    connector = Mock(
        execute_sql_with_metadata=Mock(), fetch_rows=Mock(), resolve_fqn=Mock()
    )
    store, runtime = Mock(), Mock()
    binding = api.Binding(connector, store, runtime=runtime, owned=[store.close])
    operations = [
        binding.execution.execute_sql_with_metadata,
        partial(binding.rows.fetch_rows, limit=1),
        binding.connector.resolve_fqn,
        binding.certification_store.get_latest,
        binding.runtime.run_from_yaml,
        partial(binding.resolve_destination, "silver"),
    ]
    binding.close()
    binding.close()
    store.close.assert_called_once_with()
    for operation in operations:
        with pytest.raises(api.BindingClosedError):
            operation("unused")
    for name in ("execution", "rows", "connector", "certification_store", "runtime"):
        with pytest.raises(api.BindingClosedError):
            getattr(binding, name)
    assert connector.mock_calls == []
    assert runtime.mock_calls == []
    store.get_latest.assert_not_called()


def test_legacy_config_opens_spark_only_on_demand(tmp_path, monkeypatch):
    from skifer.services import execution

    config_file = tmp_path / "config.yaml"
    config_file.write_text("environments: {}\n")
    engine = Mock(db="cat", is_local=True, _spark_mode="local")
    engine.get_target_schema.return_value = "silver_dev"
    create = Mock(return_value=engine)
    monkeypatch.setattr(execution, "_default_engine_factory", create)
    with pytest.raises(api.BindingConfigError, match="SKIFER_PROVIDER"):
        api.open_binding(tmp_path, provider="unknown", environ={})
    create.assert_not_called()
    binding = api.open_binding(tmp_path, environ={})
    create.assert_called_once_with(str(config_file), None)
    assert binding.resolve_destination("silver", "orders") == "cat.silver_dev.orders"
    binding.close()
    engine.spark.stop.assert_called_once_with()


def test_public_spark_factory_opens_legacy_runtime(tmp_path, spark):
    from skifer import SkiferEngine, project_init

    project_init.init_project(tmp_path)
    config_path = tmp_path / "config.yaml"
    for factory in (api._legacy_binding, api.open_spark_binding):
        binding = factory(config_path)
        try:
            assert isinstance(binding.runtime._resource, SkiferEngine)
            assert binding.runtime.config == yaml.safe_load(config_path.read_bytes())
            assert binding.project_root == tmp_path
        finally:
            binding.close()


def test_offline_startup_borrowed_duckdb(tmp_path):
    config(tmp_path, {"local": {"factory": "__main__:create"}})
    script = """
import sys
from importlib.abc import MetaPathFinder

class BlockRuntime(MetaPathFinder):
    attempts = []
    def find_spec(self, fullname, path, target=None):
        if fullname in engine_modules or fullname.split('.')[0] in ('pyspark', 'fastapi'):
            self.attempts.append(fullname)
            raise ImportError(fullname)

engine_modules = set(sys.argv[2:])
guard = BlockRuntime()
sys.meta_path.insert(0, guard)
import duckdb
from skifer.core.connector import ExecutionResult
from skifer.services.binding import Binding, BindingClosedError, open_binding
from skifer.observability.certification_store import SqliteCertificationStore
connection = duckdb.connect()

class Reader:
    def execute_sql_with_metadata(self, sql):
        return ExecutionResult(connection.cursor().execute(sql))

    def fetch_rows(self, result, limit):
        try:
            if limit < 0:
                raise ValueError('negative limit')
            return [dict(zip([c[0] for c in result.description], row))
                    for row in result.fetchmany(limit)]
        finally:
            result.close()

def create():
    store = SqliteCertificationStore(':memory:')
    return Binding(Reader(), store, owned=[store.close])

binding = open_binding(sys.argv[1], provider='local')
run = binding.execution.execute_sql_with_metadata
assert binding.rows.fetch_rows(run('SELECT 42 AS n').dataframe, 1) == [{'n': 42}]
binding.close()
try:
    run('SELECT 99')
except BindingClosedError:
    pass
else:
    raise AssertionError('stale execution')
assert connection.execute('SELECT 1').fetchone() == (1,)
connection.close()
assert not guard.attempts, guard.attempts
"""
    # Block every module shipped only by the engine wheel in the source checkout.
    from tests.test_packaging import RUNTIME_MODULES

    modules = [path.removesuffix(".py").replace("/", ".") for path in RUNTIME_MODULES]
    subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), *modules],
        check=True,
        cwd=Path(__file__).resolve().parents[1],
    )


def test_only_startup_config_can_name_factory(tmp_path, factory):
    other = tmp_path / "other.yaml"
    other.write_text(yaml.safe_dump({"providers": {"local": SPEC}}))
    environment = {"SKIFER_PROVIDER": "local", "SKIFER_CONFIG_PATH": str(other)}
    with pytest.raises(TypeError):
        api.open_binding(tmp_path, factory=SPEC["factory"], environ=environment)
    with pytest.raises(TypeError):
        api.open_binding(tmp_path, config_path=other, environ=environment)
    with pytest.raises(api.BindingConfigError, match="config.yaml"):
        api.open_binding(tmp_path, environ=environment)
    factory[0].assert_not_called()


@pytest.mark.parametrize("stage", ["load", "open"])
def test_factory_failure_discards_original_exception(tmp_path, factory, stage):
    options = {"schema": "private-schema", "dsn": "private-connection"}
    config(tmp_path, {"local": dict(SPEC, options=options)})
    importer, create, _ = factory
    failing_call = importer if stage == "load" else create
    failing_call.side_effect = RuntimeError(str(options))
    with pytest.raises(api.BindingFactoryError) as caught:
        api.open_binding(tmp_path, provider="local", environ={})
    assert caught.value.__context__ is None
    assert caught.value.__cause__ is None
    assert all(value not in str(caught.value) for value in options.values())


def test_close_rejects_new_lookups_on_retained_resources(factory):
    _, create, connector = factory
    connector.client = SimpleNamespace()
    connector.client.name = "borrowed"
    binding = create()
    resource = binding.connector
    client = resource.client
    binding.close()
    for name in ("client", "resolve_fqn", "execute_sql_with_metadata", "fetch_rows"):
        with pytest.raises(api.BindingClosedError):
            getattr(resource, name)
    assert client.name == "borrowed"


@pytest.mark.parametrize("module", ["local_factory", "local_factory.provider"])
def test_project_factory_precedes_cached_namesake(tmp_path, monkeypatch, module):
    from importlib import import_module

    external = tmp_path / "installed"
    root = tmp_path / "project"
    cwd = root / "notebooks"
    cwd.mkdir(parents=True)
    external.mkdir()
    relative_file = Path(*module.split(".")).with_suffix(".py")
    for base in (external, root):
        if relative_file.parent != Path("."):
            package = base / relative_file.parent
            package.mkdir()
            (package / "__init__.py").touch()
    (external / relative_file).write_text("def create(): raise AssertionError('external factory')\n")
    file = root / relative_file
    file.write_text(
        "from skifer.services.binding import Binding\n"
        "from unittest.mock import Mock\n"
        "def create():\n"
        "    from .marker import value\n"
        "    connector = Mock(execute_sql_with_metadata=Mock(), fetch_rows=Mock(), resolve_fqn=Mock())\n"
        "    return Binding(connector, value)\n"
    )
    file.with_name("marker.py").write_text("value = object()\n")
    monkeypatch.chdir(cwd)
    monkeypatch.syspath_prepend(str(external))
    for name in {"local_factory", module}:
        monkeypatch.setitem(sys.modules, name, None)
        del sys.modules[name]
    namesake = import_module(module)
    path_before = sys.path.copy()
    config(root, {"local": {"factory": f"{module}:create"}})
    api.open_binding(root, provider="local", environ={}).close()
    assert sys.modules[module] is namesake
    assert sys.path == path_before


@pytest.mark.parametrize("target", ["a..b:f", ".a:f"])
def test_invalid_factory_module_refused_before_lookup(tmp_path, factory, monkeypatch, target):
    importer, create, _ = factory
    config(tmp_path, {"local": {"factory": target}})
    with pytest.raises(api.BindingConfigError, match="factory"):
        api.open_binding(tmp_path, provider="local", environ={})
    joinpath = Mock(side_effect=AssertionError("unexpected path lookup"))
    monkeypatch.setattr(Path, "joinpath", joinpath)
    with pytest.raises(api.BindingConfigError, match="factory module"):
        api._factory_module(tmp_path, target.split(":")[0])
    joinpath.assert_not_called()
    importer.assert_not_called()
    create.assert_not_called()


def test_local_factory_relative_import_loads_sibling(tmp_path):
    (tmp_path / "helper.py").write_text("name = 'project helper'\n")
    (tmp_path / "provider.py").write_text("from . import helper\n")
    assert api._factory_module(tmp_path, "provider").helper.name == "project helper"


@pytest.mark.parametrize("symlink", [False, True])
def test_dotenv_ignores_git_fsmonitor(tmp_path, symlink):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    dotenv = tmp_path / ".env"
    if symlink:
        dotenv.symlink_to("target")
    dotenv.write_text("X=1")
    hook = tmp_path / "monitor"
    hook.write_text("#!/bin/sh\ntouch ran\n")
    hook.chmod(0o755)
    subprocess.run(["git", "-C", str(tmp_path), "config", "core.fsmonitor", str(hook)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "ls-files"], check=True)
    assert (tmp_path / "ran").exists(), "control: plain git runs the monitor"
    (tmp_path / "ran").unlink()
    assert api._project_dotenv(tmp_path) == dotenv
    assert not (tmp_path / "ran").exists()
