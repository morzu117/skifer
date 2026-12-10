"""Operator-selected, transport-independent execution bindings."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from contextlib import ExitStack, contextmanager
from hashlib import sha256
from importlib import import_module
from importlib.machinery import ModuleSpec
from importlib.util import module_from_spec
from inspect import signature
import os
import keyword
from pathlib import Path
import re
import subprocess
import sys
from threading import RLock
from typing import Any

from dotenv import dotenv_values, load_dotenv
import yaml

from skifer.core.connector import ExecutionContract, ExecutionResult, RowsContract
from skifer.services.context import ResourceUnavailable


class BindingConfigError(ValueError):
    """Startup configuration or provider selection was refused."""


class BindingFactoryError(RuntimeError):
    """The selected factory could not be loaded or could not open a binding."""


class BindingClosedError(ResourceUnavailable, RuntimeError):
    """The binding no longer admits operations."""


class _Resource:
    """Check at lookup and invocation, including previously captured methods."""

    def __init__(self, binding: Binding, resource: Any):
        self._binding = binding
        self._resource = resource

    def wraps_resource(self, candidate) -> bool:
        """Check registry identity without disclosing the unguarded resource."""
        self._binding._check_open()
        return self._resource is candidate

    def __getattr__(self, name):
        binding = self._binding
        binding._check_open()
        with binding._lock:
            binding._check_open()
            value = getattr(self._resource, name)
        if not callable(value):
            return value

        def invoke(*args, **kwargs):
            binding._check_open()
            with binding._lock:
                binding._check_open()
                return value(*args, **kwargs)

        if name == "read_quarantine":
            # Preserve optional-limit discovery without exposing the unguarded method.
            try:
                invoke.__signature__ = signature(value)
            except (TypeError, ValueError):
                pass
        return invoke


class _Connector(_Resource):
    def __getattribute__(self, name):
        if name in ("execute_sql_with_metadata", "fetch_rows"):
            self._binding._check_open()
        return super().__getattribute__(name)

    # Explicit protocol methods also support Python 3.12 static protocol checks.
    def execute_sql_with_metadata(self, sql: str) -> ExecutionResult:
        return self.__getattr__("execute_sql_with_metadata")(sql)

    def fetch_rows(self, result: Any, limit: int) -> list[dict[str, Any]]:
        return self.__getattr__("fetch_rows")(result, limit)


class Binding:
    (
    """A factory supplies live resources and cleanup callbacks for owned resources."""
    """

    A binding's lock serializes guarded operations. close() waits for the
    current operation to finish. Closing rejects new resource attribute
    lookups and calls through previously obtained guarded methods. A
    non-callable value already returned, such as a nested client, remains
    outside the binding's guard.
    """
    )

    def __init__(
        self,
        connector,
        certification_store,
        *,
        runtime=None,
        unity_catalog_services: Iterable[str] = (),
        resolve_destination: Callable[[str, str], str] | None = None,
        owned: Iterable[Callable[[], None]] = (),
    ):
        if not isinstance(connector, ExecutionContract) or not isinstance(
            connector, RowsContract
        ):
            raise BindingFactoryError(
                "Binding requires an execution and bounded-row connector."
            )
        if certification_store is None:
            raise BindingFactoryError("Binding requires a certification store.")
        self._lock = RLock()
        self.provider_stages: tuple[str, ...] = ()
        self.project_environments: tuple[tuple[str, str | None], ...] = ()
        self.unity_catalog_services = frozenset(unity_catalog_services)
        self._closed = False
        self._connector = _Connector(self, connector)
        self._store = _Resource(self, certification_store)
        self._runtime = None if runtime is None else _Resource(self, runtime)
        self._destination = resolve_destination
        self._cleanup = ExitStack()
        for release in owned:
            self._cleanup.callback(release)

    def _check_open(self):
        if self._closed:
            raise BindingClosedError("BindingClosedError: binding has been closed or replaced.")

    @contextmanager
    def operation(self):
        """Keep a compound operation, including bounded row reads, on one binding."""
        self._check_open()
        with self._lock:
            self._check_open()
            yield

    @property
    def connector(self):
        self._check_open()
        return self._connector

    @property
    def execution(self) -> ExecutionContract:
        return self.connector

    @property
    def rows(self) -> RowsContract:
        return self.connector

    @property
    def certification_store(self):
        self._check_open()
        return self._store

    @property
    def runtime(self):
        self._check_open()
        return self._runtime

    def require_run_registry(self) -> None:
        """Publication and outcome reads must use the same physical registry."""
        with self.operation():
            if not self._store.wraps_resource(getattr(self.runtime, "certification_store", None)):
                raise ResourceUnavailable(
                    "The Spark runtime must publish to the binding's certification store."
                )

    def resolve_destination(self, layer: str, table: str) -> str:
        self._check_open()
        with self._lock:
            self._check_open()
            if self._destination is not None:
                return self._destination(layer, table)
            if self.runtime is not None:
                layer = self.runtime.get_target_schema(layer)
            return self.connector.resolve_fqn(f"{layer}.{table}")

    def invalidate(self) -> None:
        """Stop admitting operations without waiting for the current one."""
        self._closed = True

    def close_if_idle(self) -> bool:
        """Release resources synchronously if no other thread holds the binding."""
        if not self._lock.acquire(blocking=False):
            return False
        try:
            self.close()
            return True
        finally:
            self._lock.release()

    def close(self) -> None:
        """Invalidate this binding before releasing owned resources in reverse order."""
        self.invalidate()
        with self._lock:
            self._cleanup.close()


def _validate_options(value):
    if isinstance(value, dict):
        for name, child in value.items():
            if not isinstance(name, str):
                raise BindingConfigError("Provider option names must be strings.")
            credential = name.casefold().endswith(("token", "password", "secret", "key"))
            if credential and child not in (None, "", [], {}):
                raise BindingConfigError(
                    "Supply provider credentials through the environment."
                )
            _validate_options(child)
    elif isinstance(value, list):
        for child in value:
            _validate_options(child)


def _rule_modules(raw: dict) -> tuple[str, ...]:
    modules = raw.get("rule_modules", [])
    if not isinstance(modules, list) or not all(
        isinstance(name, str) and all(part.isidentifier() and not keyword.iskeyword(part)
                                      for part in name.split("."))
        for name in modules
    ):
        raise BindingConfigError("rule_modules must be a list of dotted Python module names.")
    return tuple(modules)


def _provider_config(raw):
    from skifer.mcp.config import MCPConfigError, _import_target

    if not isinstance(raw, dict):
        raise BindingConfigError("providers must be a mapping.")
    for key, spec in raw.items():
        if not isinstance(key, str) or not key.strip() or ":" in key:
            raise BindingConfigError("Expected a provider key.")
        if not isinstance(spec, dict) or set(spec) - {
            "factory",
            "options",
            "environments",
        }:
            raise BindingConfigError("Invalid provider fields.")
        try:
            target = _import_target(spec.get("factory"), "factory")
        except MCPConfigError:
            raise BindingConfigError(
                "Provider factory must use 'module:callable' syntax."
            ) from None
        if not all(part.isidentifier() for part in re.split(r"[.:]", target)):
            raise BindingConfigError("Invalid dotted provider factory name.")
        options = spec.get("options", {})
        if not isinstance(options, dict):
            raise BindingConfigError("Provider options must be a mapping.")
        _validate_options(options)
        envs = spec.get("environments", [])
        if not isinstance(envs, list) or not all(
            isinstance(e, str) and e.strip() for e in envs
        ):
            raise BindingConfigError("Provider environments must be a list of names.")
    return raw


def spark_acquisition_mode(engine) -> str:
    """Read the legacy runtime acquisition mode, including borrowed Spark sessions."""
    return getattr(engine, "_spark_mode", "unknown")


def _legacy_binding(config: Path) -> Binding:
    from skifer.core.spark_connector import SparkConnector
    from skifer.services.execution import _default_engine_factory

    engine = _default_engine_factory(str(config), None)
    with ExitStack() as cleanup:
        cleanup.callback(engine.certification_store.close)
        cleanup.callback(engine.monitor.history.close)
        if spark_acquisition_mode(engine) == "local":
            cleanup.callback(engine.spark.stop)
        connector = SparkConnector(engine.backend, catalog=engine.db)
        binding = Binding(
            connector,
            engine.certification_store,
            runtime=engine,
            unity_catalog_services=("metric views", "tags", "lineage") if not engine.is_local else (),
            resolve_destination=lambda layer, table: connector.resolve_fqn(
                f"{engine.get_target_schema(layer)}.{table}"
            ),
        )
        binding.project_root = config.parent
        binding.rule_modules = _rule_modules(engine.config) if isinstance(engine.config, dict) else ()
        binding._cleanup.enter_context(cleanup.pop_all())
    return binding


def open_spark_binding(config_path: str | Path) -> Binding:
    """Open the historical Spark runtime using the supplied project config.yaml.

    Call close() on the returned binding to release its owned resources.
    """
    return _legacy_binding(Path(config_path).absolute())


def _project_dotenv(root: Path) -> Path:
    path = root / ".env"
    if path.is_symlink():
        target = path.resolve()
        if any((p / ".git").exists() for p in target.parents):
            try:
                tracked_target = subprocess.run(
                    ["git", "--literal-pathspecs", "-C", str(target.parent), "ls-files", "-z", "--", target.name],
                    capture_output=True, check=True, timeout=3,
                ).stdout
            except (OSError, subprocess.SubprocessError):
                raise BindingConfigError("Cannot verify that the .env target is untracked.") from None
            if tracked_target:
                raise BindingConfigError("Use an untracked .env target.")
    if path.is_file() and any((p / ".git").exists() for p in (root, *root.parents)):
        try:
            tracked = subprocess.run(
                ["git", "-C", str(root), "ls-files", "-z", "--", ".env"],
                capture_output=True,
                check=True,
                timeout=3,
            ).stdout
        except (OSError, subprocess.SubprocessError):
            raise BindingConfigError(
                "Cannot verify that the project .env is untracked."
            ) from None
        if tracked:
            raise BindingConfigError(
                "Use an untracked .env or the process environment."
            )
    return path


def open_binding(
    project_dir: str | Path,
    *,
    provider: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> Binding:
    (
    """Open from the trusted startup root. Only configured keys can select code."""
    """

    Under Plan 49 D5, project_dir is an operator-controlled startup root and
    must never be derived from a request. Its config.yaml names the factory
    that this function executes. provider= and SKIFER_PROVIDER select a
    configured key.
    """
    )
    root = Path(project_dir).resolve()
    return _open_binding_file(root / "config.yaml", provider, environ, legacy=_legacy_binding)


def _factory_module(root: Path, module: str):
    """Import a project factory under a per-root package, or use normal Python lookup."""
    root = root.resolve()
    if not all(part.isidentifier() for part in module.split(".")):
        raise BindingConfigError("Invalid dotted provider factory module name.")
    target = root.joinpath(*module.split("."))
    if not (target.with_suffix(".py").is_file() or (target / "__init__.py").is_file()):
        return import_module(module)

    # A private package keeps relative imports and Python's module cache scoped
    # to this project, even when another factory with the same name is loaded.
    namespace = "_skifer_project_" + sha256(os.fsencode(root)).hexdigest()
    if namespace not in sys.modules:
        spec = ModuleSpec(namespace, loader=None, is_package=True)
        spec.submodule_search_locations = [str(root)]
        sys.modules.setdefault(namespace, module_from_spec(spec))
    return import_module(f"{namespace}.{module}")


def _open_binding_file(config, provider, environ, *, legacy):
    """Select from this operator-owned file. The caller supplies its legacy opener."""
    root = config.parent
    try:
        raw = yaml.safe_load(config.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError):
        raise BindingConfigError("Cannot read project config.yaml as YAML.") from None
    if not isinstance(raw, dict):
        raise BindingConfigError("Project configuration must be a mapping.")
    modules = _rule_modules(raw)
    providers = _provider_config(raw.get("providers", {}))
    dotenv_path = _project_dotenv(root)
    environment = os.environ if environ is None else environ
    key = provider if provider is not None else environment.get("SKIFER_PROVIDER")
    if key is None:
        key = dotenv_values(dotenv_path).get("SKIFER_PROVIDER")
    if key is None:
        if "providers" not in raw:
            if environ is None:
                load_dotenv(dotenv_path, override=False)
            return legacy(config)
        raise BindingConfigError("Select a configured provider with SKIFER_PROVIDER.")
    if not isinstance(key, str) or key not in providers:
        declared_keys = ", ".join(sorted(providers)) or "(none)"
        raise BindingConfigError(
            "Unknown provider key. Select a configured provider with SKIFER_PROVIDER. "
            f"Declared providers: {declared_keys}."
        )

    spec = providers[key]
    # Snapshot only this provider's stages before acquiring any resources.
    declared = spec.get("environments", [])
    environments = raw.get("environments", {})
    priority = raw.get("priority_check", declared)
    if declared and (not isinstance(priority, list) or not isinstance(environments, dict)):
        raise BindingConfigError("Expected a priority_check list and an environments mapping.")
    project_environments = tuple(
        (name, environments[name].get("catalog"))
        for name in priority if name in declared and isinstance(environments.get(name), dict)
    ) if declared else ()
    module, path = spec["factory"].split(":")
    try:
        factory = _factory_module(root, module)
        for part in path.split("."):
            factory = getattr(factory, part)
    except Exception:
        loaded = False
    else:
        loaded = True
    if not loaded:
        raise BindingFactoryError("Provider factory could not be loaded.")
    if not callable(factory):
        raise BindingFactoryError("Provider factory is not callable.")
    if environ is None:
        load_dotenv(dotenv_path, override=False)
    try:
        binding = factory(**spec.get("options", {}))
    except Exception:
        opened = False
    else:
        opened = True
    if not opened:
        raise BindingFactoryError("Provider factory failed to open the binding.")
    if not isinstance(binding, Binding):
        raise BindingFactoryError("Provider factory must return a Binding.")
    binding.project_root = root
    binding.rule_modules = modules
    binding.stage_settings = {name.upper(): environments[name] for name, _ in project_environments}
    binding.provider_stages = tuple(declared)
    binding.project_environments = project_environments
    return binding
