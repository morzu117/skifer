"""Local service composition root used by optional transports."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from functools import lru_cache
from functools import partial
from itertools import islice
from pathlib import Path
from typing import Any

import yaml

from skifer.agentic.data_service import AgentReadyDataService
from skifer.agentic.hub import AgenticHub
from skifer.observability.certification_store import SqliteCertificationStore
from skifer.observability.history import SqliteHistoryStore
from skifer.observability.metadata_store import MetadataRegistryQuery, SqliteMetadataStore
from skifer.semantic.semantic import SemanticEngine
from skifer.services.agents import AgentService
from skifer.services.binding import Binding, BindingClosedError
from skifer.services.context import HARD_MAX_PAGE_SIZE
from skifer.services.governance import _bounded_rows, _read_with_optional_limit
from skifer.services.execution import ExecutionService
from skifer.services.governance import GovernanceService
from skifer.services.project import ProjectService
from skifer.services.quality import QualityService
from skifer.services.rules import RuleService
from skifer.services.semantic import SemanticService


@dataclass(frozen=True)
class ServiceContainer:
    project: ProjectService
    rules: RuleService
    semantic: SemanticService
    governance: GovernanceService
    quality: QualityService
    agents: AgentService
    execution: ExecutionService
    data_service: AgentReadyDataService


class _CatalogOnlyCore:
    """Core-shaped object that keeps catalog reads Spark-free."""

    def __init__(self, config: dict[str, Any], environment: str):
        self.config = config
        self.env = environment
        self.db = None

    def _get_backend(self):
        raise BindingClosedError("BindingClosedError: connect an execution session before querying data.")


class _DisconnectedCatalog(SemanticEngine):
    def query_with_evidence(self, *args, **kwargs):
        # Reject before policy evaluation or compilation, even in enforce mode.
        return self.core._get_backend()


def _read_session_result(method, name, /, *args, **kwargs):
    """Detach iterator results from their provider while the operation is active."""
    result = method(*args, **kwargs)
    if isinstance(result, Iterator) or name == "list_incidents":
        return tuple(result)
    return result


class _SessionResource:
    """Capture one session for a service call, including its result materialization."""

    def __init__(self, execution, select):
        self._execution = execution
        self._select = select

    def __getattr__(self, name):
        binding = self._execution.active_binding()
        if binding is None:
            return getattr(self._select(None), name)
        with binding.operation():
            attribute = getattr(self._select(binding), name)
        if not callable(attribute):
            return attribute

        if name == "read_quarantine":
            def read_quarantine(dataset, limit=HARD_MAX_PAGE_SIZE + 1):
                with binding.operation():
                    result = _read_with_optional_limit(attribute, dataset, limit)
                    if any(callable(getattr(result, op, None)) for op in ("take", "collect")):
                        return _bounded_rows(result, limit)
                    return list(islice(result, limit))

            return read_quarantine

        attribute = partial(_read_session_result, attribute, name)

        def invoke(*args, **kwargs):
            with binding.operation():
                return attribute(*args, **kwargs)

        return invoke


def build_services(project_dir: str, *, provider: str | None = None) -> ServiceContainer:
    """Wire local services without creating a Spark session."""
    root = Path(project_dir).expanduser().resolve()
    config_path = root / "config.yaml"
    config: dict[str, Any] = {}
    if config_path.is_file():
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        if isinstance(loaded, dict):
            config = loaded

    certification_store = SqliteCertificationStore(str(root / ".skifer_certification.db"))
    history_store = SqliteHistoryStore(str(root / ".skifer_observability.db"))
    metadata_store = SqliteMetadataStore(str(root / ".skifer_metadata.db"))
    environment = config.get("default_env", "DEV")
    # The backend-only engine looks up its stage using a lowercase name.
    semantic_config = dict(config)
    semantic_config["environments"] = {
        name.lower(): settings for name, settings in config.get("environments", {}).items()
    }
    stage = semantic_config["environments"].get(environment.lower(), {})
    execution = ExecutionService(
        project_dir=root, provider=provider, environment=environment,
        is_production=bool(stage.get("is_production", False)),
    )
    models_dir = str(root / "semantic_models")
    catalog = _DisconnectedCatalog(
        _CatalogOnlyCore(semantic_config, environment),
        models_dir=models_dir,
        certification_store=certification_store,
    )
    registry_query = MetadataRegistryQuery(metadata_store)

    @lru_cache(maxsize=1)
    def bound_engine(binding: Binding):
        runtime = binding.runtime
        return SemanticEngine.from_backend(
            binding.connector,
            models_dir=models_dir,
            config=semantic_config,
            environment=getattr(runtime, "env", environment),
            catalog=getattr(runtime, "db", None),
            certification_store=binding.certification_store,
        )

    def engine_for(binding):
        return catalog if binding is None else bound_engine(binding)

    def data_for(binding):
        return AgentReadyDataService(engine_for(binding), lineage_graph=registry_query)

    def store_for(binding):
        return certification_store if binding is None else binding.certification_store

    data_service = _SessionResource(execution, data_for)
    store = _SessionResource(execution, store_for)
    hub = AgenticHub(semantic_engine=_SessionResource(execution, engine_for))
    return ServiceContainer(
        project=ProjectService(str(root)),
        rules=RuleService(str(root)),
        semantic=SemanticService(data_service, models_dir=models_dir),
        governance=GovernanceService(
            store,
            metadata_store=metadata_store,
            metadata_registry_query=registry_query,
        ),
        quality=QualityService(
            history_store,
            incident_store=store,
        ),
        agents=AgentService(hub),
        execution=execution,
        data_service=data_service,
    )


__all__ = ["ServiceContainer", "build_services"]
