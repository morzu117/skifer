"""Portable notebook access to the operator's project binding."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from skifer.core.connector import RowsContract
from skifer.core.dialect import render
from skifer.core.sql_compiler import quote_fqn
from skifer.services.binding import Binding, BindingConfigError, open_binding
from skifer.services.context import HARD_MAX_QUERY_ROWS, ResourceUnavailable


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

    def preview(self, layer: str, table: str, limit: int = 20) -> list[dict[str, Any]]:
        """Read up to limit rows from the physical destination (1 to 1,000)."""
        if type(limit) is not int or not 1 <= limit <= HARD_MAX_QUERY_ROWS:
            raise ValueError(f"limit must be an integer from 1 to {HARD_MAX_QUERY_ROWS}.")
        binding = self._binding
        with binding.operation():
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


@contextmanager
def open_project(root: str | Path | None = None, provider: str | None = None) -> Iterator[ProjectSession]:
    """Open config.yaml in root (default: current directory) for a notebook."""
    binding = open_binding(Path.cwd() if root is None else root, provider=provider)
    try:
        yield ProjectSession(binding)
    finally:
        binding.close()
