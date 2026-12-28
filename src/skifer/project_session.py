"""Portable notebook access to the operator's project binding."""

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib import import_module
from importlib.machinery import PathFinder, all_suffixes
from importlib.util import find_spec
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml

from skifer.core import pipeline, project_trust
from skifer.core.authoring_policy import authoring_run_boundary, resolve_allow_raw_sql
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.core.connector import RowsContract
from skifer.core.dialect import render
from skifer.core.sql_compiler import quote_fqn
from skifer.services.binding import Binding, BindingConfigError, _provider_config, _rule_modules, open_binding
from skifer.services.context import HARD_MAX_QUERY_ROWS, ResourceUnavailable


@dataclass(frozen=True)
class ProjectRun:
    run_id: str
    target_fqn: str


def _validate_destination(layer: str, table: str) -> None:
    for name in (layer, table):
        if not isinstance(name, str) or not name.isidentifier():
            raise ValueError("Destination layer and table must each be a single identifier.")


def _validate_rule_module(name: str, root: Path) -> None:
    root = root.resolve()

    def in_project(path):
        resolved = Path(path).resolve()
        return resolved.is_relative_to(root) and not {
            "site-packages", "dist-packages"
        }.intersection(resolved.relative_to(root).parts)

    # find_spec("pkg.child") imports pkg. Walk its search path instead so
    # every declaration can be checked before any package initializer runs.
    parts = name.split(".")
    locations = None
    for index in range(len(parts)):
        prefix = ".".join(parts[:index + 1])
        try:
            if index == 0 or prefix in sys.modules:
                spec = find_spec(prefix)
            else:
                # Search for the child relative to its parent locations. A
                # dotted namespace spec would require an imported parent.
                spec = PathFinder.find_spec(parts[index], locations)
        except (ImportError, ValueError):
            spec = None
        if spec is None:
            break
        locations = spec.submodule_search_locations
        if spec.origin is None:
            if index + 1 == len(parts) or not locations or not all(map(in_project, locations)):
                break
        elif (spec.origin in {"built-in", "frozen"} or not in_project(spec.origin)
              or not Path(spec.origin).is_file()):
            break
        if index + 1 == len(parts):
            return
        if locations is None:
            break
    raise BindingConfigError(f"rule_modules entry {name!r} must resolve to a project file.")


class ProjectSession:
    """Notebook operations on a single binding, valid inside open_project()."""

    def __init__(self, binding: Binding):
        self._binding = binding
        self._env: str | None = None

    @property
    def env(self) -> str | None:
        """Detect the stage on first use, in the selected provider only."""
        binding = self._binding
        with binding.operation():
            return self._resolve_environment()

    def _resolve_environment(self) -> str | None:
        if self._env is None:
            self._env = self._detect_environment()
        return self._env

    def _detect_environment(self) -> str | None:
        binding = self._binding
        runtime_env = getattr(binding.runtime, "env", None)
        candidates = binding.project_environments
        if runtime_env is not None:
            if binding.provider_stages and runtime_env.upper() not in {
                stage.upper() for stage in binding.provider_stages
            }:
                raise BindingConfigError("Runtime stage is outside the selected provider.")
            return runtime_env
        for name, catalog in candidates:
            if not catalog or catalog == getattr(binding.connector, "catalog", None):
                return name.upper()
            check = getattr(binding.connector, "check_catalog_access", None)
            if check is not None and check(catalog):
                return name.upper()
        if binding.provider_stages:
            raise BindingConfigError("No accessible stage in the selected provider.")
        return None

    @authoring_run_boundary
    def run_from_yaml(
        self, path: str | Path, target_layer: str, target_table_name: str | None = None,
        params: dict | None = None, *, mode="overwrite", accepted_conditions=(),
    ) -> ProjectRun:
        """Publish a project pipeline and return its run ID and physical target."""
        binding = self._binding
        if mode not in ("overwrite", "append"):
            raise ValueError(f"Unsupported write mode {mode!r}; expected overwrite or append.")
        with binding.operation():
            source = binding.project_root / path
            table = source.stem if target_table_name is None else target_table_name
            _validate_destination(target_layer, table)
            if not source.is_file():
                raise FileNotFoundError(source)
            if mode == "append" and binding.runtime is not None:
                raise ValueError("The Spark runtime does not support a project write mode of append.")
            env = self._resolve_environment()
            if binding.runtime is None:
                return self._publish_sql(source, target_layer, table, params, env, mode, accepted_conditions)

            target = binding.resolve_destination(target_layer, table)
            # Let the engine merge params and load the YAML exactly once. Its hook
            # runs after schema validation and before rules are resolved or data is read.
            def prepare(schema):
                nonlocal target
                if schema.get("data_product") is not None:
                    binding.require_run_registry()
                    if getattr(binding.runtime, "monitor", None) is None:
                        raise ResourceUnavailable("Certified publication requires a monitor.")
                sink = schema.get("sink") or {}
                if sink.get("type") in ("jdbc", "postgres"):
                    target = f"{sink.get('schema') or target_layer}.{sink.get('table') or table}"
                for module in binding.rule_modules:
                    _validate_rule_module(module, binding.project_root)
                for module in binding.rule_modules:
                    import_module(module)

            run_id = binding.runtime.run_from_yaml(
                str(source), target_layer, table, params, _after_load=prepare,
            )
            return ProjectRun(run_id, target)

    def _publish_sql(self, source, layer, table, params, env, mode, accepted_conditions):
        binding = self._binding
        settings = binding.stage_settings.get(env, {})
        defaults = settings.get("params")
        if defaults is not None and not isinstance(defaults, dict):
            raise BindingConfigError("Environment params must be a mapping.")
        merged = {**(defaults or {}), "env": env, "catalog": settings.get("catalog"), **(params or {})}
        allow_raw_sql = resolve_allow_raw_sql(settings)
        schema = load_schema(str(source), params=merged, allow_raw_sql=allow_raw_sql, _warn_legacy=False)
        parsed = parse_to_ir(schema)
        check = pipeline.preflight(
            parsed, binding.connector, action="publish", mode=mode,
            accepted_conditions=accepted_conditions, allow_raw_sql=allow_raw_sql,
        )
        if not check.ok:
            raise pipeline.PublicationRefused("\n".join(check.blocking))
        target = binding.resolve_destination(layer, table)
        run_id = str(uuid4())
        pipeline.publish(parsed, binding.connector, target, mode, allow_raw_sql=allow_raw_sql,
                         certification_store=binding.certification_store)
        return ProjectRun(run_id, target)

    def preview(self, layer: str, table: str, limit: int = 20) -> list[dict[str, Any]]:
        """Read up to limit rows from the physical destination (1 to 1,000)."""
        if type(limit) is not int or not 1 <= limit <= HARD_MAX_QUERY_ROWS:
            raise ValueError(f"limit must be an integer from 1 to {HARD_MAX_QUERY_ROWS}.")
        binding = self._binding
        with binding.operation():
            _validate_destination(layer, table)
            rows = binding.rows
            if not isinstance(rows, RowsContract):
                raise ResourceUnavailable("preview requires RowsContract.")
            # Stage detection belongs to first use. A rejected limit or missing
            # row reader must not cause even a catalog probe.
            self._resolve_environment()
            target = binding.resolve_destination(layer, table)
            sql = render(
                f"SELECT * FROM {quote_fqn(target)} LIMIT {limit}",
                binding.connector.capabilities.dialect,
            )
            result = binding.execution.execute_sql_with_metadata(sql)
            return rows.fetch_rows(result.dataframe, limit)[:limit]


def _check_project_inputs(root: Path, raw: dict, cwd: Path) -> None:
    def check(path: Path, *, optional: bool = False) -> None:
        if optional:
            try:
                path.lstat()
            except (FileNotFoundError, NotADirectoryError):
                return
            except OSError:
                pass  # Let the trust check report inaccessible paths.
        reason = project_trust.untrusted_reason(path)
        if reason:
            raise BindingConfigError(
                f"{path} {reason}. Fix ownership/permissions or call open_project(root=...)."
            )

    check(root)
    check(root / "config.yaml")
    check(root / ".env", optional=True)
    # The Spark engine loads the first .env above cwd, which may precede the root's.
    for directory in (cwd, *cwd.parents):
        if directory == root:
            break
        if os.path.lexists(directory / ".env"):
            check(directory)
            check(directory / ".env")
    modules = list(_rule_modules(raw))
    providers = _provider_config(raw.get("providers", {}))
    modules.extend(spec["factory"].split(":")[0] for spec in providers.values())
    # Modules may also resolve from project directories on sys.path, such as src/.
    # Relative entries, including "" in an interactive session, mean cwd.
    paths = (Path(os.path.normpath(cwd / entry)) for entry in sys.path if isinstance(entry, str))
    bases = [root, *(path for path in dict.fromkeys(paths)
                     if path != root and path.is_relative_to(root))]
    for module in modules:
        for base in bases:
            component = base
            for part in module.split("."):
                component = component / part
                files = (stem.with_name(stem.name + suffix) for suffix in all_suffixes()
                         for stem in (component, component / "__init__"))
                for path in (component, *files):
                    if os.path.lexists(path):
                        check(base)
                        check(path)


@contextmanager
def open_project(root: str | Path | None = None, provider: str | None = None) -> Iterator[ProjectSession]:
    """Open the explicit root or the nearest project containing the current directory."""
    if root is None:
        cwd = Path.cwd()
        home = Path.home().resolve()
        candidates = (cwd, *cwd.parents)
        mount = project_trust.WORKSPACE_ROOT
        workspace = "DATABRICKS_RUNTIME_VERSION" in os.environ and cwd.is_relative_to(mount)
        if not workspace and not cwd.is_relative_to(home):
            limit = next((i for i, path in enumerate(candidates) if (path / ".git").exists()), 0)
            candidates = candidates[:limit + 1]
        for candidate in candidates:
            if workspace and (candidate == mount or candidate.parent == mount):
                break
            if candidate == home or candidate in home.parents:
                break
            config = candidate / "config.yaml"
            if config.is_file():
                try:
                    raw = yaml.safe_load(config.read_text(encoding="utf-8"))
                except (OSError, UnicodeError, yaml.YAMLError):
                    raw = None
                if isinstance(raw, dict) and ("environments" in raw or "providers" in raw):
                    _check_project_inputs(candidate, raw, cwd)
                    root = candidate
                    break
            if (candidate / ".git").exists():
                break
        if root is None:
            raise BindingConfigError(
                f"Cannot read a Skifer project config.yaml from {cwd}. Try open_project(root=...)."
            )
    binding = open_binding(root, provider=provider)
    try:
        yield ProjectSession(binding)
    finally:
        binding.close()
