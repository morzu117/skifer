"""
SemanticEngine — interface entre les modèles YAML et l'exécution Spark/SQL.

Architecture catalog-first avec chargement lazy :
  - Au démarrage : seul semantic_catalog.yaml est chargé (O(1)).
  - Les YAML complets sont chargés à la demande (cache en mémoire).
  - Le LLM reçoit uniquement le résumé du catalogue (~500 tokens).
  - Spark n'est touché qu'à l'exécution (query / create_view).
"""

from __future__ import annotations

import datetime
import copy
from dataclasses import is_dataclass, replace
from functools import partial
from hashlib import sha256
import logging
import os
from pathlib import Path
from threading import Lock
import time
import unicodedata
from typing import Any
from uuid import uuid4

import yaml

from skifer.core.config import group_output_settings, validate_group_component
from skifer.core.connector import CatalogContract, PublicationContract
from skifer.core.connector import ExecutionContract
from skifer.core.dialect import TARGETS

from ..observability.tracing import (
    TRACE_FORMAT_VERSION,
    NoOpTracer,
    TraceContext,
    configured_span_scope,
    current_trace_context,
    is_valid_trace_id,
    set_span_attribute,
    trace_context_scope,
)

from .access_policy import (
    CertificationDecision,
    CertificationOverride,
    ConsumerContext,
    SemanticAccessDenied,
    evaluate,
)
from .atlas_export import export_provenance
from .atlas_manifest import AtlasManifest, AtlasModel, AtlasScope, checked_entry, load_manifest, manifest_link
from .atlas_manifest import incomplete_periods
from .domain import is_atlas_model
from .calendar import CalendarDef, parse_calendar
from .dependencies import BoundModel
from .dependencies import SemanticDependency, resolve_dependencies
from .evidence import (
    EvidencePolicy,
    MissingCertificationSnapshot,
    SemanticExecutionError,
    SemanticEvidence,
    SemanticResult,
    SourceEvidence,
    build_metric_evidence,
    hash_definition,
    hash_sql,
)

from .model_extension import merge_extension
from .validator import _SAFE_IDENTIFIER


logger = logging.getLogger(__name__)


def _validate_view_catalog(catalog: str | None) -> None:
    if catalog is None:
        return
    if not isinstance(catalog, str) or any(
        char in """.`"'; """ or unicodedata.category(char) == "Cc" for char in catalog
    ):
        raise ValueError(f"Invalid catalog: {catalog!r}")


def _resolve_literal_fqn(resolve_fqn, name: str) -> str:
    value = resolve_fqn(name)
    parts = value.split(".") if isinstance(value, str) else []
    if (len(parts) not in (2, 3) or not all(part.strip() for part in parts)
            or any(char in value for char in """'`"[]""")):
        raise ValueError(f"resolve_fqn must return a literal, unquoted schema.table "
                         f"or catalog.schema.table, received {value!r}")
    return value


class SemanticEngine:
    """
    Interface entre les modèles sémantiques YAML et l'exécution Spark.

    Chargement :
        engine = SemanticEngine(core_engine)
        # → charge semantic_catalog.yaml uniquement (léger)

    Navigation (sans Spark) :
        engine.list_models()
        engine.list_models(tags=["gold"], summary=True)
        engine.get_model_summary("kpi_orders.erp")

    Exécution :
        from skifer.semantic.resolver import SemanticQuery
        sq = SemanticQuery(model_name="kpi_orders.erp", metrics=["gross_revenue"],
                           group_by=["region"])
        df = engine.query(sq)                    # → DataFrame
        fqn = engine.create_view(sq, "v_ca_emea")  # → FQN vue
    """

    def __init__(
        self,
        core_engine,
        models_dir: str = "semantic_models",
        certification_store=None,
        *,
        utc_now=None,
        monotonic=None,
        dialect: str = "databricks",
        _backend=None,
    ):
        """
        Args:
            core_engine: Instance SkiferEngine (session Spark + config).
            models_dir:  Chemin vers le répertoire semantic_models/.
                         Peut être absolu ou relatif à la racine du projet.
            certification_store: Store optionnel de certification sémantique.
        """
        self._injected_backend = _backend is not None
        self._resolve_fqn = getattr(_backend, "resolve_fqn", None)
        if self._resolve_fqn is not None:
            self._resolve_fqn = partial(_resolve_literal_fqn, self._resolve_fqn)
        self.core = core_engine
        group_output_settings(self._env_config())
        if dialect not in TARGETS:
            raise ValueError(f"Unsupported semantic SQL dialect: {dialect!r}.")
        self.dialect = dialect
        # Note: self.spark supprimé — toutes les requêtes SQL passent par self.core._get_backend().execute_sql()
        self.models_dir = self._resolve_models_dir(models_dir)
        self.certification_store = certification_store
        self._utc_now = utc_now or (lambda: datetime.datetime.now(datetime.timezone.utc))
        self._monotonic = monotonic or time.monotonic
        self.certification_warning_count = 0
        self._catalog: dict[str, dict] = self._load_catalog()
        self._cache: dict[str, dict] = {}  # cache des YAML complets chargés
        self._model_cache_lock = Lock()
        self._extension_bytes: dict[str, bytes] = {}
        self._atlas_manifests: dict[Path, AtlasManifest] = {}
        self._atlas_entries: dict[str, tuple[AtlasModel, AtlasScope]] = {}
        self._calendar_cache: dict[str | tuple[str, Path], CalendarDef] = {}

        print(
            f"🧠 [SemanticEngine] Catalogue chargé — "
            f"{len(self._catalog)} modèles indexés."
        )

    @classmethod
    def from_backend(
        cls,
        backend,
        *,
        models_dir: str = "semantic_models",
        catalog: str | None = None,
        environment: str = "DEV",
        config: dict | None = None,
        certification_store=None,
        utc_now=None,
        monotonic=None,
        dialect: str | None = None,
    ) -> "SemanticEngine":
        """Build a semantic runtime around an injected SQL backend, without Spark.

        ``backend`` must satisfy ``ExecutionContract`` or expose the historical
        ``execute_sql(sql)`` method (supported without deprecation). The caller owns
        connectivity and result limits. Certification remains enforced here.
        """
        if backend is None or not (
            isinstance(backend, ExecutionContract)
            or callable(getattr(backend, "execute_sql", None))
        ):
            raise TypeError("A SQL backend with an execution method is required.")
        if catalog is not None and not isinstance(catalog, str):
            raise TypeError("catalog must be text or None.")
        if not isinstance(environment, str) or not environment:
            raise ValueError("environment must be non-empty text.")
        if config is not None and not isinstance(config, dict):
            raise TypeError("config must be a mapping or None.")

        connector_dialect = getattr(getattr(backend, "capabilities", None), "dialect", None)
        if dialect is not None and connector_dialect is not None and dialect != connector_dialect:
            raise ValueError(f"Explicit dialect '{dialect}' conflicts with connector dialect '{connector_dialect}'")
        if dialect is None:
            dialect = connector_dialect if connector_dialect is not None else "databricks"

        class _BackendCore:
            def __init__(self):
                self.db = catalog
                self.env = environment
                self.config = config if config is not None else {}

            def _get_backend(self):
                return backend

        return cls(
            _BackendCore(),
            _backend=backend,
            models_dir=models_dir,
            certification_store=certification_store,
            utc_now=utc_now,
            monotonic=monotonic,
            dialect=dialect,
        )

    @property
    def tracer(self):
        """Share the core tracer without adding a constructor dependency."""
        return getattr(self.core, "tracer", None) or getattr(
            self.core, "_tracer", NoOpTracer()
        )

    @property
    def _tracing_required(self) -> bool:
        config = getattr(self.core, "_tracing_config", None)
        return bool(getattr(config, "required", False))

    def _trace_span(self, name: str, attributes: dict | None = None):
        return configured_span_scope(
            self.tracer,
            name,
            attributes=attributes,
            required=self._tracing_required,
        )

    # ------------------------------------------------------------------
    # Résolution du répertoire
    # ------------------------------------------------------------------

    def _resolve_models_dir(self, models_dir: str) -> str:
        if os.path.isabs(models_dir):
            return models_dir

        # src/skifer/semantic/semantic.py → parents[3] = project root
        project_root = Path(__file__).parents[3]
        return str(project_root / models_dir)

    # ------------------------------------------------------------------
    # Catalogue
    # ------------------------------------------------------------------

    def _load_catalog(self) -> dict[str, dict]:
        """
        Charge semantic_catalog.yaml.
        Retourne un dict {model_key: catalog_entry}.
        """
        catalog_path = os.path.join(self.models_dir, "semantic_catalog.yaml")
        if not os.path.exists(catalog_path):
            return {}

        with open(catalog_path, encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

        models = raw.get("models", [])
        return {m["key"]: m for m in models}

    def reload_catalog(self) -> None:
        """Recharge le catalogue depuis le disque (après un SemanticBuilder.build())."""
        with self._model_cache_lock:
            self._catalog = self._load_catalog()
            self._cache.clear()
            self._extension_bytes.clear()
            self._atlas_manifests.clear()
            self._atlas_entries.clear()
            self._calendar_cache.clear()
        print(
            f"🔄 [SemanticEngine] Catalogue rechargé — "
            f"{len(self._catalog)} modèles."
        )

    # ------------------------------------------------------------------
    # Lazy loading
    # ------------------------------------------------------------------

    def _get_model(self, model_key: str) -> dict:
        # Keep the extension identity and the cached model from different reads
        # from being published together when requests share this engine.
        with self._model_cache_lock:
            return self._load_cached_model(model_key)

    def _load_cached_model(self, model_key: str) -> dict:
        """
        Retourne le modèle complet (YAML chargé).
        Charge le fichier uniquement si pas déjà en cache.

        Raises:
            ValueError: Si la clé n'existe pas dans le catalogue.
        """
        entry = self._catalog.get(model_key)
        extension = None
        if entry and entry.get("file"):
            extension_path = Path(self.models_dir, entry["file"]).with_suffix(".extend.yaml")
            try:
                extension = extension_path.read_bytes()
            except FileNotFoundError:
                pass
            except OSError as exc:
                self._cache.pop(model_key, None)
                raise ValueError(f"{extension_path.name}: cannot read extension") from exc
        if extension != self._extension_bytes.get(model_key):
            self._cache.pop(model_key, None)

        if model_key not in self._cache:
            if entry is None:
                available = self.list_models(summary=True)
                raise ValueError(
                    f"❌ Modèle '{model_key}' introuvable dans le catalogue. "
                    f"Disponible : {[m['key'] for m in available]}"
                )
            file_path = os.path.join(self.models_dir, entry["file"])
            with open(file_path, encoding="utf-8") as f:
                content = yaml.safe_load(f)
            # Un fichier YAML peut contenir plusieurs modèles : on prend le premier
            models_in_file = content.get("models", [])
            if not models_in_file:
                raise ValueError(
                    f"❌ Le fichier '{entry['file']}' ne contient aucun modèle."
                )
            model = models_in_file[0]
            from .domain import atlas_additivity_errors

            errors = atlas_additivity_errors(model)
            if errors:
                raise ValueError(errors[0])
            if is_atlas_model(model):
                link = manifest_link(model)
                try:
                    model_file = Path(file_path).resolve()
                    manifest_path = (model_file.parent / link).resolve()
                    manifest = self._atlas_manifests.get(manifest_path)
                    if manifest is None:
                        manifest = load_manifest(manifest_path)
                    atlas_entry = checked_entry(manifest, manifest_path.parent, model, model_key, model_file)
                except (OSError, RuntimeError):
                    raise ValueError(f"Model '{model_key}', R8: repair the manifest link '{link}'.") from None
                except ValueError as exc:
                    raise ValueError(
                        f"Model '{model_key}', Atlas manifest '{link}': {exc}. "
                        "Correct the atlas-export/v1 declaration."
                    ) from None
            if extension is not None:
                try:
                    document = yaml.safe_load(extension)
                except (yaml.YAMLError, RecursionError, ValueError) as exc:
                    raise ValueError(f"{extension_path.name}: malformed extension YAML") from exc
                model = merge_extension(model, document, extension_path, model_key)
                self._extension_bytes[model_key] = extension
            else:
                self._extension_bytes.pop(model_key, None)
            if is_atlas_model(model):
                self._atlas_manifests[manifest_path] = manifest
                self._atlas_entries[model_key] = atlas_entry, manifest.scope
            else:
                self._atlas_entries.pop(model_key, None)
            self._cache[model_key] = model

        return self._cache[model_key]

    def _atlas_model_entry(self, model_key: str) -> tuple[AtlasModel, AtlasScope] | None:
        self._get_model(model_key)
        return self._atlas_entries.get(model_key)

    def _get_calendar(self, calendar_key: str, *, path: Path | None = None) -> CalendarDef:
        """Load a semantic or manifest-relative calendar on first use."""
        cache_key = calendar_key if path is None else (calendar_key, path)
        if cache_key not in self._calendar_cache:
            calendar_path = path or Path(self.models_dir, "calendars", f"{calendar_key}.yaml")
            try:
                with open(calendar_path, encoding="utf-8") as handle:
                    payload = yaml.safe_load(handle)
            except (OSError, yaml.YAMLError) as exc:
                raise ValueError(
                    f"Calendar '{calendar_key}' could not be loaded from "
                    f"'{calendar_path}'."
                ) from exc
            try:
                calendar = parse_calendar(payload)
            except ValueError as exc:
                raise ValueError(
                    f"Calendar '{calendar_key}' is invalid: {exc}"
                ) from exc
            if calendar.key != calendar_key:
                raise ValueError(
                    f"Calendar file for '{calendar_key}' declares key "
                    f"'{calendar.key}'."
                )
            self._calendar_cache[cache_key] = calendar
        return self._calendar_cache[cache_key]

    # ------------------------------------------------------------------
    # Navigation (catalogue uniquement — pas de lecture YAML)
    # ------------------------------------------------------------------

    def list_models(
        self,
        tags: list[str] | None = None,
        layer: str | None = None,
        summary: bool = False,
    ) -> list[dict]:
        """
        Liste les modèles depuis le catalogue uniquement.

        Args:
            tags:    Filtre sur les tags (ex: ["orders", "gold"]).
                     Logique OR : retourne si le modèle a AU MOINS un des tags.
            layer:   Filtre sur le layer (ex: "gold").
            summary: Si True, retourne uniquement key + description
                     (format compact pour injection dans les prompts LLM).

        Returns:
            Liste de dicts catalogue (ou résumés si summary=True).
        """
        results = list(self._catalog.values())

        if tags:
            results = [
                m for m in results
                if any(t in m.get("tags", []) for t in tags)
            ]
        if layer:
            results = [m for m in results if m.get("layer") == layer]

        if summary:
            return [
                {
                    "key": m["key"],
                    "description": m.get("description", ""),
                    "dimensions": m.get("dimensions", []),
                    "metrics": m.get("metrics", []),
                    "entities": m.get("entities", []),
                    "related_models": m.get("related_models", []),
                }
                for m in results
            ]
        return results

    def get_model_summary(self, model_key: str) -> dict:
        """Retourne l'entrée catalogue d'un modèle (sans charger le YAML complet)."""
        entry = self._catalog.get(model_key)
        if entry is None:
            raise ValueError(f"❌ Modèle '{model_key}' introuvable dans le catalogue.")
        return entry

    # ------------------------------------------------------------------
    # Exécution — query (DataFrame)
    # ------------------------------------------------------------------

    def query(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        consumer_context: ConsumerContext | None = None,
        override: CertificationOverride | None = None,
    ) -> Any:
        """
        Exécute une SemanticQuery et retourne un DataFrame PySpark.

        Args:
            semantic_query: SemanticQuery produite par le GenBIAgent (via QueryResolver).

        Returns:
            DataFrame PySpark résultant de la requête sémantique.
        """
        return self.query_with_evidence(
            semantic_query,
            consumer_context=consumer_context,
            override=override,
        ).dataframe

    def query_with_evidence(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        consumer_context: ConsumerContext | None = None,
        override: CertificationOverride | None = None,
        *,
        evidence_policy: EvidencePolicy | None = None,
        evidence_id: str | None = None,
        compiled_at: datetime.datetime | None = None,
    ) -> SemanticResult:
        """Execute a semantic query and return its DataFrame with safe evidence.

        The returned evidence snapshots the final certification recheck and
        records safe compilation and execution metadata without retaining a
        live backend or DataFrame reference.
        """
        # Precedence is deliberate: an already-active root owns correlation.
        # Otherwise an explicit ConsumerContext.trace_id seeds the new root.
        # With a NoOpTracer there is no active root, so evidence retains the
        # historical explicit ConsumerContext.trace_id behaviour.
        active = current_trace_context(self.tracer)
        requested_trace_id = (
            consumer_context.trace_id if consumer_context is not None else None
        )
        seed_trace_id = (
            requested_trace_id
            if requested_trace_id is not None and is_valid_trace_id(requested_trace_id)
            else None
        )
        root_context = TraceContext(trace_id=active.trace_id or seed_trace_id)
        with trace_context_scope(
            self.tracer, root_context, required=self._tracing_required
        ):
            with self._trace_span(
                "skifer.semantic.query",
                {"skifer.trace_version": TRACE_FORMAT_VERSION},
            ):
                return self._query_with_evidence(
                    semantic_query,
                    consumer_context=consumer_context,
                    override=override,
                    evidence_policy=evidence_policy,
                    evidence_id=evidence_id,
                    compiled_at=compiled_at,
                )

    def _query_with_evidence(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        consumer_context: ConsumerContext | None = None,
        override: CertificationOverride | None = None,
        *,
        evidence_policy: EvidencePolicy | None = None,
        evidence_id: str | None = None,
        compiled_at: datetime.datetime | None = None,
    ) -> SemanticResult:
        """Business flow for :meth:`query_with_evidence`, shared by all tracers."""
        from skifer.semantic.resolver import QueryResolver
        from .planner import SemanticPlanner

        model = self._get_model(semantic_query.model_name)
        model = self._bind_model(model)
        with self._trace_span(
            "skifer.semantic.policy", {"model_key": semantic_query.model_name}
        ) as policy_span:
            mode, context, deps, _certifications, preflight_policy = (
                self._enforce_certification_gate_with_evaluation(
                    semantic_query.model_name,
                    model,
                    consumer_context,
                    semantic_query=semantic_query,
                    override=override,
                )
            )
            set_span_attribute(
                policy_span,
                "decision",
                preflight_policy.decision.value,
                required=self._tracing_required,
            )
        resolver = QueryResolver(SemanticPlanner(self), dialect=self.dialect)
        with self._trace_span(
            "skifer.semantic.compile", {"model_key": semantic_query.model_name}
        ):
            resolved = resolver.resolve(
                semantic_query, model, self.core.db, consumer_context=context
            )
        return self._query_with_evidence_from_resolved(
            semantic_query,
            model,
            resolved,
            context=context,
            mode=mode,
            deps=deps,
            override=override,
            evidence_policy=evidence_policy,
            evidence_id=evidence_id,
            compiled_at=compiled_at,
        )

    def _query_with_evidence_from_resolved(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        model: dict,
        resolved: Any,
        *,
        context: ConsumerContext | None,
        mode: str,
        deps: tuple,
        override: CertificationOverride | None = None,
        evidence_policy: EvidencePolicy | None = None,
        evidence_id: str | None = None,
        compiled_at: datetime.datetime | None = None,
    ) -> SemanticResult:
        """Execute an already gated and compiled query with evidence.

        This private seam lets ``GenBIAgent`` retain its preflight and
        clarification flow while sharing the single evidence execution path.
        It always performs the final dependency-aware certification recheck.
        """
        deps, certifications, policy = self._recheck_plan_certification(
            semantic_query,
            model,
            resolved,
            context=context,
            mode=mode,
            deps=deps,
            override=override,
        )

        compiled_at = compiled_at or self._utc_now()
        evidence_policy = evidence_policy or EvidencePolicy.redacted()
        evidence = SemanticEvidence(
            evidence_id=evidence_id or str(uuid4()),
            trace_id=(
                current_trace_context(self.tracer).trace_id
                or (context.trace_id if context is not None else None)
            ),
            model_keys=tuple(resolved.model_keys) or (semantic_query.model_name,),
            metrics=build_metric_evidence(
                resolved.selected_expressions,
                self._lineage_columns(resolved),
            ),
            dimensions=tuple(semantic_query.group_by),
            normalized_filters=self._normalized_filters(
                semantic_query, evidence_policy, resolved
            ),
            sources=self._source_evidence(
                resolved, deps, certifications, policy=policy, mode=mode
            ),
            policy=policy,
            sql_hash=hash_sql(resolved.full_sql),
            sql_dialect=resolved.dialect,
            sql_text=(
                resolved.full_sql
                if evidence_policy.include_sql and not resolved.policy_filters
                else None
            ),
            sql_redacted=not evidence_policy.include_sql or bool(resolved.policy_filters),
            statement_id=None,
            compiled_at=compiled_at,
            executed_at=None,
        )
        if not resolved.policy_filters:
            logger.debug("🔎 [SemanticEngine] SQL :\n%s", resolved.full_sql)
        backend = self.core._get_backend()
        started = self._monotonic()
        try:
            execute_with_metadata = getattr(backend, "execute_sql_with_metadata", None)
            compute_type = "statement_execution" if execute_with_metadata else "spark"
            with self._trace_span(
                "skifer.sql.execute",
                {"sql_hash": evidence.sql_hash, "compute_type": compute_type},
            ) as sql_span:
                if execute_with_metadata is None:
                    dataframe = backend.execute_sql(resolved.full_sql)
                    statement_id = None
                else:
                    execution_result = execute_with_metadata(resolved.full_sql)
                    dataframe = execution_result.dataframe
                    statement_id = execution_result.statement_id
                set_span_attribute(
                    sql_span,
                    "statement_id",
                    statement_id,
                    required=self._tracing_required,
                )
        except Exception as exc:
            failed_evidence = replace(
                evidence,
                executed_at=self._utc_now(),
                execution_status="failed",
                execution_duration_seconds=max(0.0, self._monotonic() - started),
                execution_error_type=type(exc).__name__,
            )
            if resolved.policy_filters:
                raise SemanticExecutionError(
                    "Semantic SQL execution failed.", evidence=failed_evidence
                ) from None
            raise SemanticExecutionError(str(exc), evidence=failed_evidence) from exc

        completed_evidence = replace(
            evidence,
            statement_id=statement_id,
            executed_at=self._utc_now(),
            execution_status="succeeded",
            execution_duration_seconds=max(0.0, self._monotonic() - started),
        )
        return SemanticResult(
            dataframe=dataframe,
            evidence=completed_evidence,
            backend=backend,
        )

    def _recheck_plan_certification(
        self,
        semantic_query,
        model: dict,
        resolved,
        *,
        context: ConsumerContext | None,
        mode: str,
        deps: tuple[SemanticDependency, ...],
        override: CertificationOverride | None = None,
    ) -> tuple[tuple[SemanticDependency, ...], tuple[Any, ...], Any]:
        """Recheck certification against every dataset in the compiled plan."""
        # The preflight can only see the root model — the join path does not
        # exist yet. The recheck runs against every dataset the compiled plan
        # actually reads: a multi-model query otherwise obtains an ALLOW that
        # was decided on the root table alone, and reads the joined datasets
        # without any of them ever being certified.
        with self._trace_span(
            "skifer.semantic.policy", {"model_key": semantic_query.model_name}
        ) as policy_span:
            _mode, _context, deps, certifications, policy = (
                self._enforce_certification_gate_with_evaluation(
                    semantic_query.model_name,
                    model,
                    context,
                    mode=mode,
                    # In `off` mode the gate short-circuits before looking at
                    # dependencies at all, so resolving them would be work the
                    # mode exists to avoid.
                    deps=(
                        deps
                        if mode == "off"
                        else self._plan_dependencies(resolved, model)
                    ),
                    # Sources compiled from bound models already carry connector identities.
                    deps_are_resolved=isinstance(model, BoundModel),
                    semantic_query=semantic_query,
                    resolved=resolved,
                    count_warning=False,
                    override=override,
                )
            )
            set_span_attribute(
                policy_span,
                "decision",
                policy.decision.value,
                required=self._tracing_required,
            )
        return deps, certifications, policy


    # ------------------------------------------------------------------
    # Compilation evidence (Plan 29, slice 4.2)
    # ------------------------------------------------------------------

    def _lineage_columns(self, resolved) -> dict:
        """Resolve source columns for the selected metrics only.

        Models already sit in the lazy cache at this point: the compilation just
        read them. Nothing extra is loaded here.
        """
        from ..lineage.tracker import LineageTracker

        selected_by_model: dict[str, set[str]] = {}
        for expression in resolved.selected_expressions:
            selected_by_model.setdefault(expression.model_key, set()).add(expression.name)

        columns: dict[tuple[str, str], set[str]] = {}
        for model_key, names in selected_by_model.items():
            model = self._cache.get(model_key)
            if model is None:
                # Lineage stays unresolved rather than triggering a load, and
                # `build_metric_evidence` records that instead of reporting the
                # metric as having no sources at all.
                continue
            subgraph = LineageTracker.selected_subgraph(model, names)
            for edge in subgraph.edges:
                columns.setdefault((model_key, edge.target_column), set()).add(
                    edge.source_column
                )
        return columns


    def _bind_model(self, model: dict) -> dict:
        if self._resolve_fqn is not None and model.get("table") and not isinstance(model, BoundModel):
            return BoundModel(model, self._resolve_fqn)
        return model

    def _plan_dependencies(self, resolved, root_model: dict) -> tuple[SemanticDependency, ...]:
        """Every dataset the compiled plan reads, in a stable order.

        ``resolve_dependencies`` handles one model at a time; a multi-model plan
        needs each joined model's table too, or the gate rules on a strict
        subset of what the query touches.
        """
        if isinstance(root_model, BoundModel):
            return tuple(SemanticDependency(table) for table in dict.fromkeys(resolved.sources))
        dependencies: list[SemanticDependency] = []
        seen: set[str] = set()
        for model_key in resolved.model_keys or ():
            model = self._cache.get(model_key) or (
                root_model if model_key == root_model.get("key") else None
            )
            if model is None and model_key in self._catalog:
                # An extension edit can evict a joined model after compilation.
                model = self._get_model(model_key)
            if model is None:
                continue
            for dependency in resolve_dependencies(model):
                if dependency.dataset not in seen:
                    seen.add(dependency.dataset)
                    dependencies.append(dependency)
        if not dependencies:
            return resolve_dependencies(root_model)
        return tuple(dependencies)

    @staticmethod
    def _source_evidence(
        resolved,
        dependencies,
        certifications,
        *,
        policy,
        mode: str,
    ) -> tuple[SourceEvidence, ...]:
        # Keyed by the certification's own dataset rather than zipped against
        # `dependencies`: a positional zip silently truncates to the shorter of
        # the two, dropping the tail without a word.
        certification_by_dataset = {
            certification.dataset: certification
            for certification in certifications
            if getattr(certification, "dataset", None)
        }
        overridden = "OVERRIDDEN" in policy.reasons
        if (
            mode != "off"
            and policy.decision == CertificationDecision.ALLOW
            and not overridden
        ):
            missing = tuple(
                dataset
                for dataset in resolved.sources
                if certification_by_dataset.get(dataset) is None
            )
            if missing:
                raise MissingCertificationSnapshot(
                    "Certification snapshot missing under ALLOW for: "
                    + ", ".join(missing)
                    + ". The gate allowed the query without evaluating these "
                    "datasets, so the decision does not cover what was read."
                )

        return tuple(
            SourceEvidence(
                dataset=dataset,
                contract_id=None,
                contract_version=getattr(certification, "contract_version", None),
                definition_hash=getattr(certification, "definition_hash", None),
                certification_status=(
                    "OVERRIDDEN"
                    if overridden and certification is None
                    else getattr(certification, "status", "MISSING")
                    if mode != "off"
                    else "NOT_EVALUATED"
                ),
                certified_at=getattr(certification, "certified_at", None),
                load_age_seconds=None,
                data_age_seconds=None,
                certification_run_id=None,
                certification_level=getattr(certification, "certification_level", None),
                certification_target=getattr(certification, "certification_target", None),
            )
            for dataset in resolved.sources
            for certification in (certification_by_dataset.get(dataset),)
        )

    @staticmethod
    def _normalized_filters(semantic_query, evidence_policy, resolved=None) -> tuple[dict, ...]:
        normalized = []
        for item in semantic_query.filters:
            entry = {"column": item.get("column"), "operator": item.get("operator")}
            if "value" in item:
                entry["value"] = (
                    item["value"]
                    if (
                        evidence_policy.include_filter_values
                        and item.get("column") not in evidence_policy.sensitive_columns
                    )
                    else "<redacted>"
                )
            normalized.append(entry)
        if resolved is not None:
            for model_key, sql in resolved.base_filters:
                normalized.append({
                    "model_key": model_key,
                    "column": "base_filter",
                    "operator": "sql",
                    "origin": "policy",
                    "definition_hash": hash_definition(sql),
                })
            for item in resolved.policy_filters:
                normalized.append({
                    "model_key": item["model_key"],
                    "column": item["column"],
                    "operator": "eq",
                    "origin": "policy",
                    "value": "<redacted>",
                })
        return tuple(normalized)

    # ------------------------------------------------------------------
    # Exécution — create_view
    # ------------------------------------------------------------------

    def create_view(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        view_name: str | None = None,
        consumer_context: ConsumerContext | None = None,
        override: CertificationOverride | None = None,
    ) -> str:
        """
        Crée une vue SQL dans Databricks depuis une SemanticQuery.

        Le schéma cible est résolu depuis semantic_views_schema dans config.yaml
        (avec suffix sandbox si applicable).

        Args:
            semantic_query: SemanticQuery avec mode="view".
            view_name:      Nom court de la vue (prioritaire sur semantic_query.view_name).

        Returns:
            FQN complet de la vue créée (ex: "`catalog`.`semantic_views_dev`.`v_ca_region`").
        """
        name = view_name or semantic_query.view_name
        # An explicitly empty override must not fall back to a model-generated name.
        if view_name is not None:
            name = view_name
        if name is not None and (not isinstance(name, str) or not _SAFE_IDENTIFIER.fullmatch(name)):
            raise ValueError(f"Invalid name: {name!r}")
        if not name:
            raise ValueError(
                f"Invalid name: {name!r}. "
                "❌ create_view() requiert un nom de vue (view_name ou "
                "semantic_query.view_name)."
            )

        _validate_view_catalog(self.core.db)
        self._validated_view_schema()

        backend = self.core._get_backend()
        publish_view = getattr(backend, "create_or_replace_view", None)
        if not callable(publish_view) and self.dialect != "databricks":
            from skifer.core.pipeline import PublicationRefused

            raise PublicationRefused("Semantic view publication requires create_or_replace_view")

        resolved, mode, certifications = self._resolve_publication(
            semantic_query, consumer_context, override, object_type="view"
        )
        catalog_fqn = self.core.db
        target_schema = self._resolve_view_schema()
        select_sql = resolved.full_sql
        if mode != "off":
            definition_comment = self._semantic_definition_comment(
                semantic_query.model_name,
                mode,
                certifications,
            )
            select_sql = f"{definition_comment}\n{select_sql}"

        parts = (target_schema, name) if catalog_fqn is None else (catalog_fqn, target_schema, name)
        view_fqn = ".".join(parts) if callable(publish_view) else ".".join(f"`{part}`" for part in parts)
        print(f"🏗️  [SemanticEngine] Création de la vue : {view_fqn}")
        if callable(publish_view):
            publish_view(view_fqn, select_sql)
        else:
            backend.execute_sql(f"CREATE OR REPLACE VIEW {view_fqn} AS\n{select_sql}")
        print(f"✅ [SemanticEngine] Vue créée : {view_fqn}")
        return view_fqn

    def _resolve_publication(self, semantic_query, consumer_context, override, *, object_type):
        """Apply the same preflight, planner, row policy and recheck to each persistent output."""
        from skifer.semantic.resolver import QueryResolver
        from .planner import SemanticPlanner

        model = self._get_model(semantic_query.model_name)
        model = self._bind_model(model)
        mode, context, deps, _certifications = self.enforce_certification_gate(
            semantic_query.model_name,
            model,
            consumer_context,
            override=override,
            semantic_query=semantic_query,
        )
        catalog_fqn = self.core.db
        _validate_view_catalog(catalog_fqn)

        resolver = QueryResolver(SemanticPlanner(self), dialect=self.dialect)
        resolved = resolver.resolve(
            semantic_query, model, catalog_fqn, consumer_context=context
        )
        if resolved.policy_filters:
            from skifer.core.pipeline import PublicationRefused

            raise PublicationRefused(
                f"A persistent {object_type} cannot capture a consumer row policy"
            )
        deps, certifications, _policy = self._recheck_plan_certification(
            semantic_query,
            model,
            resolved,
            context=context,
            mode=mode,
            deps=deps,
            override=override,
        )

        return resolved, mode, certifications

    def publish_group_output(
        self,
        semantic_query: "SemanticQuery",  # noqa: F821
        *,
        name: str,
        audience: str,
        consumer_context: ConsumerContext | None = None,
        override: CertificationOverride | None = None,
    ) -> str:
        """Overwrite an Atlas output table for an audience entitled to its declared entities."""
        from skifer.core.pipeline import PublicationRefused

        validate_group_component(name, "name")
        validate_group_component(audience, "audience")
        catalog = self.core.db
        _validate_view_catalog(catalog)
        schema = self._resolve_view_schema()
        table = f"{name}__{audience}"
        fqn = ".".join((schema, table) if catalog is None else (catalog, schema, table))

        settings = group_output_settings(self._env_config())
        if settings is None:
            raise PublicationRefused("To publish a Group output, declare group_output in config.yaml")
        montage, audiences = settings
        if montage != "single_provider":
            raise PublicationRefused(f"Group output montage '{montage}' is not qualified for publication")
        if audience not in audiences:
            raise PublicationRefused(f"Unknown group_output audience '{audience}'")
        entry = self._atlas_model_entry(semantic_query.model_name)
        if entry is None:
            raise PublicationRefused("Group output requires an Atlas root model with a declared entity scope")

        resolved, _, _ = self._resolve_publication(
            semantic_query, consumer_context, override, object_type="table"
        )
        _, scope = entry
        expected = [entity.id for entity in scope.expected_entities]
        root_dimension = (semantic_query.model_name, scope.entity_dimension)
        filters = []
        for item in semantic_query.filters:
            column = item["column"]
            dimension = resolved.filter_dimensions.get(column)
            if dimension is None:
                raise PublicationRefused(f"Unbound Group output filter: {column}")
            if dimension == root_dimension:
                filters.append(item)
        if filters:
            operator = filters[0].get("operator", "eq")
            if len(filters) != 1 or operator not in ("eq", "in"):
                raise PublicationRefused(f"Group output accepts one eq or in filter on '{scope.entity_dimension}'")
            value = filters[0].get("value")
            selected = value if operator == "in" and isinstance(value, list) else [value]
            if not selected or any(entity not in expected for entity in selected):
                raise PublicationRefused(f"Select declared entity ids on '{scope.entity_dimension}'")
            expected = [entity for entity in expected if entity in selected]
        missing = [entity for entity in expected if entity not in audiences[audience]]
        if missing:
            raise PublicationRefused(f"Audience '{audience}' lacks entitlement to entities: {', '.join(missing)}")

        connector = self.core._get_backend()
        if not isinstance(connector, CatalogContract) or not callable(connector.table_exists):
            raise PublicationRefused("Group output requires CatalogContract (including table_exists)")
        if not isinstance(connector, PublicationContract) or not callable(connector.write_table):
            raise PublicationRefused("Group output requires PublicationContract (including write_table)")
        if "overwrite" not in getattr(getattr(connector, "capabilities", None), "writes", ()):
            raise PublicationRefused("Group output requires connector support for overwrite")
        for source in resolved.sources:
            relation = source if self._resolve_fqn is not None else self._physical_dataset(source).replace("`", "")
            try:
                exists = connector.table_exists(relation)
            except Exception as exc:
                raise PublicationRefused(f"Cannot verify Group output source '{relation}' on the active provider") from exc
            if not exists:
                raise PublicationRefused(f"Group output source '{relation}' is unavailable on the active provider")
        connector.write_table(fqn, resolved.full_sql, "overwrite")
        return fqn

    def publish_metric_views(
        self,
        model_keys: list[str] | None = None,
        *,
        consumer_context: ConsumerContext | None = None,
        dry_run: bool = False,
    ) -> "MetricViewReport":  # noqa: F821
        """
        Publie des modèles sémantiques en metric views Unity Catalog, pour Genie (Plan 42).

        `model_keys=None` publie tout le catalogue. Le gate de certification s'applique
        modèle par modèle (politique de l'environnement, comme `create_view`) : un modèle
        refusé n'est pas publié et sa vue existante est supprimée plutôt que laissée en
        place — sinon Genie continuerait de servir une définition dont la source n'est
        plus certifiée. Un modèle que la traduction ne sait pas rendre sûrement (Plan 42,
        décision D4 : relationships, métrique semi_additive, identifiant non sûr) est
        refusé de la même façon, sans bloquer la publication des autres.

        `dry_run=True` n'exécute aucun DDL : le rapport porte ce qui aurait été exécuté.
        """
        if self.dialect != "databricks":
            from skifer.core.pipeline import PublicationRefused

            raise PublicationRefused(
                f"Metric views are a Unity Catalog service unavailable for dialect '{self.dialect}'"
            )

        from skifer import _raise_if_distribution_missing

        try:
            from .metric_views import _reject_unsafe_reaggregation
            from .metric_views import MetricViewReport, MetricViewTranslationError, metric_view_ddl, view_name
        except ModuleNotFoundError as exc:
            _raise_if_distribution_missing("SemanticEngine.publish_metric_views", exc)
            raise

        keys = model_keys if model_keys is not None else [m["key"] for m in self.list_models()]
        catalog_fqn = self.core.db
        schema = self._resolve_metric_views_schema()

        published: list[str] = []
        refused: list[dict[str, str]] = []
        dropped: list[str] = []
        ddl_statements: list[str] = []

        eligible = []
        for key in keys:
            model = self._get_model(key)
            try:
                _reject_unsafe_reaggregation(model)
            except MetricViewTranslationError as exc:
                refused.append({"model": key, "reason": str(exc)})
                continue
            eligible.append((key, model))

        if eligible and not dry_run:
            self.core._get_backend().execute_sql(
                f"CREATE SCHEMA IF NOT EXISTS `{catalog_fqn}`.`{schema}`"
            )

        for key, model in eligible:
            try:
                self.enforce_certification_gate(key, model, consumer_context)
            except SemanticAccessDenied as exc:
                reason = "; ".join(exc.reasons) if exc.reasons else str(exc.decision)
                refused.append({"model": key, "reason": f"certification: {reason}"})
                try:
                    drop_ddl = (
                        f"DROP VIEW IF EXISTS `{catalog_fqn}`.`{schema}`.`{view_name(model)}`"
                    )
                except MetricViewTranslationError:
                    continue  # nom de vue non résolvable : rien à supprimer de sûr
                ddl_statements.append(drop_ddl)
                if not dry_run:
                    self.core._get_backend().execute_sql(drop_ddl)
                dropped.append(key)
                continue

            try:
                ddl = metric_view_ddl(model, catalog_fqn, schema)
            except MetricViewTranslationError as exc:
                refused.append({"model": key, "reason": str(exc)})
                continue

            ddl_statements.append(ddl)
            if not dry_run:
                self.core._get_backend().execute_sql(ddl)
            published.append(key)

        return MetricViewReport(
            published=tuple(published),
            refused=tuple(refused),
            dropped=tuple(dropped),
            ddl=tuple(ddl_statements),
        )

    def _resolve_metric_views_schema(self) -> str:
        """
        Résout le schéma cible des metric views (Plan 42, décision D2).
        Lit semantic_metric_views_schema depuis config.yaml (+ suffix sandbox si applicable).
        Fallback sur 'semantic' avec warning.
        """
        env = getattr(self.core, "env", "DEV").lower()
        config = getattr(self.core, "config", {})

        base_schema = (
            config
            .get("environments", {})
            .get(env) or {}
        ).get("semantic_metric_views_schema")

        if not base_schema:
            print(
                f"⚠️  [SemanticEngine] 'semantic_metric_views_schema' non configuré pour "
                f"l'env '{env.upper()}'. Fallback sur 'semantic'. "
                f"Ajoutez cette clé dans config.yaml pour personnaliser."
            )
            base_schema = "semantic"

        suffix = getattr(self.core, "schema_suffix", "")
        target_schema = f"{base_schema}{suffix}"
        if not _SAFE_IDENTIFIER.fullmatch(target_schema):
            raise ValueError(f"Invalid target_schema: {target_schema!r}")
        return f"{base_schema}{suffix}"

    def enforce_certification_gate(
        self,
        model_key: str,
        model: dict,
        consumer_context: ConsumerContext | None,
        *,
        mode: str | None = None,
        deps: tuple[SemanticDependency, ...] | None = None,
        semantic_query=None,
        count_warning: bool = True,
        override: CertificationOverride | None = None,
    ) -> tuple[str, ConsumerContext | None, tuple[SemanticDependency, ...], tuple[Any, ...]]:
        """Apply the public certification gate without exposing evaluation details."""
        mode, context, dependencies, certifications, _evaluation = (
            self._enforce_certification_gate_with_evaluation(
                model_key,
                model,
                consumer_context,
                mode=mode,
                deps=deps,
                semantic_query=semantic_query,
                count_warning=count_warning,
                override=override,
            )
        )
        return mode, context, dependencies, certifications

    def _enforce_certification_gate_with_evaluation(
        self,
        model_key: str,
        model: dict,
        consumer_context: ConsumerContext | None,
        *,
        mode: str | None = None,
        deps: tuple[SemanticDependency, ...] | None = None,
        deps_are_resolved: bool = False,
        resolved=None,
        semantic_query=None,
        count_warning: bool = True,
        override: CertificationOverride | None = None,
    ) -> tuple[
        str,
        ConsumerContext | None,
        tuple[SemanticDependency, ...],
        tuple[Any, ...],
        Any,
    ]:
        mode = mode or self._semantic_certification_mode()
        if mode == "off":
            policy = evaluate(
                (),
                consumer_context or self._default_consumer_context(),
                mode,
                now=self._utc_now(),
            )
            return mode, consumer_context, (), (), policy

        context = consumer_context or self._default_consumer_context()
        if deps is None:
            model = self._bind_model(model)
            deps = resolve_dependencies(model)
        elif not deps_are_resolved and getattr(self, "_resolve_fqn", None) is not None:
            deps = tuple(replace(dep, dataset=self._resolve_fqn(dep.dataset)) for dep in deps)
        certifications = (
            (None,)
            if not deps
            else tuple(
                self._get_certification(dep.dataset, context.consumer_class)
                for dep in deps
            )
        )
        changed, certifications = self._query_provenance(model_key, model, resolved, certifications)
        incomplete, pairs = self._query_completeness(model_key, model, semantic_query, resolved, certifications)
        max_age = self._semantic_certification_max_age()
        evaluation = evaluate(
            certifications,
            context,
            mode,
            now=self._utc_now(),
            override=override,
            max_age=max_age,
            provenance_changed=changed,
            incomplete=incomplete,
            incomplete_periods=pairs,
            count_warning=count_warning,
        )

        if evaluation.decision in {
            CertificationDecision.DENY,
            CertificationDecision.REQUIRE_HUMAN,
        }:
            datasets = (
                tuple(dep.dataset for dep in deps)
                if deps
                else (model_key,)
            )
            raise SemanticAccessDenied(
                model_key=model_key,
                datasets=datasets,
                decision=evaluation.decision,
                reasons=evaluation.reasons,
                evaluated_at=evaluation.evaluated_at,
                recommended_action=self._recommended_certification_action(datasets),
            )

        if evaluation.decision == CertificationDecision.WARN and count_warning:
            self.certification_warning_count += 1
            print(
                "⚠️  [SemanticEngine] Certification policy warning for "
                f"model '{model_key}': {', '.join(evaluation.reasons)}"
            )

        return mode, context, deps, certifications, evaluation

    def _query_provenance(self, root_key, root_model, resolved, certifications):
        keys = getattr(resolved, "model_keys", ()) or (root_key,)
        atlas_keys = [key for key in keys if (
            is_atlas_model(root_model) if key == root_key else key in self._atlas_entries
        )]
        if not atlas_keys:
            return False, certifications
        changed = False
        snapshots = {c.dataset: c for c in certifications if getattr(c, "dataset", None)}
        for key in atlas_keys:
            model = root_model if key == root_key else self._get_model(key)
            dataset = self._bind_model(model).get("table")
            cert = snapshots.get(dataset)
            try:
                if cert is None or not cert.definition_hash:
                    changed = True
                    continue
                store = self.certification_store
                # Older connectors return the hash and promotion time without a run locator.
                run = store.get_run(cert.run_id) if cert.run_id else store.get_latest_promoted(dataset)
                physical = dataset if self._resolve_fqn is not None else self._physical_dataset(dataset)
                if (run is None or (run.target_fqn or run.dataset) not in (dataset, physical)
                        or run.definition_hash != cert.definition_hash
                        or run.occurred_at != cert.certified_at or run.state != "PROMOTED"):
                    changed = True
                    continue
                if cert.run_id is None:
                    cert = replace(cert, run_id=run.run_id)
                    snapshots[dataset] = cert
                definition = store.get_contract_by_hash(run.contract_id, cert.definition_hash)
                if (definition is None or definition.contract_id != run.contract_id
                        or definition.definition_hash != cert.definition_hash
                        or definition.contract_version != cert.contract_version
                        or sha256(definition.canonical_json.encode()).hexdigest() != cert.definition_hash):
                    changed = True
                    continue
                stored = definition.provenance
                if stored is None:
                    changed = True
                    continue
                snapshots[dataset] = replace(cert, certification_level=stored.level,
                                             certification_target=stored.target)
                file = Path(self.models_dir, self._catalog[key]["file"]).resolve()
                current = export_provenance(
                    (file.parent / manifest_link(model)).resolve(), self.core._get_backend(),
                    self.dialect, definition.contract_version, model_key=key, model_file=file,
                )
                changed |= stored != current
            except Exception:
                # A store or connector failure is a closed policy reason. Its text can contain data.
                changed = True
        return changed, tuple(snapshots.get(getattr(c, "dataset", None), c) for c in certifications)

    def _query_completeness(self, root_key, root_model, query, resolved, certifications):
        from .planner import SemanticPlanner
        from .resolver import QueryResolver

        if query is None:
            return False, None
        keys = getattr(resolved, "model_keys", ()) or (root_key,)
        bindings = {key: self._atlas_entries[key] for key in keys
                    if key in self._atlas_entries and self._atlas_entries[key][0].completeness}
        if not bindings:
            return False, None

        models = {key: root_model if key == root_key else self._get_model(key) for key in keys}
        by_dataset = {c.dataset: c for c in certifications if getattr(c, "dataset", None)}
        incomplete = False
        pairs = set()
        for key, (entry, scope) in bindings.items():
            spec = entry.completeness
            model = models[key]
            dataset = self._bind_model(model).get("table")
            certification = by_dataset.get(dataset)
            filters = {}
            for f in query.filters:
                column = f.get("column")
                if resolved is None:
                    # An unqualified member of the root always resolves there.
                    owner, _, name = (column or "").rpartition(".")
                    dimension = (owner or root_key, name)
                else:
                    dimension = resolved.filter_dimensions.get(column)
                if dimension and dimension[0] == key:
                    filters.setdefault(dimension[1], []).append(f)
            time_filters = filters.get(spec.time_dimension, [])
            if query.period or query.date_from or query.date_to:
                date_ref = QueryResolver._planned_date_dimension_for_models(models)
                if date_ref and (date_ref.model_key, date_ref.name) == (key, spec.time_dimension):
                    start, end, *_ = SemanticPlanner(self)._resolve_dates(query, root_model)
                    if start:
                        time_filters.append({"operator": "gte", "value": start})
                    if end:
                        time_filters.append({"operator": "lte", "value": end})
            try:
                calendar = self._get_calendar(spec.calendar_key, path=spec.calendar_path)
            except ValueError:
                calendar = None
            zone = next((d.get("timezone") for d in model.get("dimensions", ())
                         if d.get("name") == spec.time_dimension), None)
            failed, affected = incomplete_periods(
                spec, scope, calendar, zone, certification, self.certification_store,
                filters.get(scope.entity_dimension, ()), time_filters,
            )
            incomplete |= failed
            pairs.update(affected)
        return incomplete, tuple(sorted(pairs))

    def _semantic_certification_mode(self) -> str:
        env_config = self._env_config()
        return env_config.get("semantic_certification_policy", "off")

    def _semantic_certification_max_age(self) -> str | None:
        env_config = self._env_config()
        return env_config.get("semantic_certification_max_age")

    def _default_consumer_context(self) -> ConsumerContext:
        env_config = self._env_config()
        return ConsumerContext(
            consumer_id="legacy",
            consumer_class=env_config.get("semantic_consumer_class", "dashboard"),
        )

    def _env_config(self) -> dict:
        context = getattr(self.core, "_context", None)
        if context is not None and hasattr(context, "env_config"):
            return context.env_config()

        env = getattr(self.core, "env", "DEV").lower()
        config = getattr(self.core, "config", {})
        env = self._environment_key(config, env)
        block = config.get("environments", {}).get(env)
        return block if isinstance(block, dict) else {}

    @staticmethod
    def _environment_key(config: dict, env: str) -> str:
        return next((key for key in config.get("environments", {}) if key.lower() == env), env)

    def _get_certification(self, dataset: str, consumer_class: str):
        if self.certification_store is None:
            return None

        try:
            if self._resolve_fqn is not None:
                return self.certification_store.get_certification(dataset, consumer_class)
            physical = self._physical_dataset(dataset)
            if physical != dataset:
                certification = self.certification_store.get_certification(
                    physical, consumer_class
                )
                if getattr(certification, "status", None) == "CERTIFIED":
                    # Keyed back on the model's name: evidence and gate match on it.
                    return self._rekeyed(certification, dataset)
                latest = getattr(self.certification_store, "get_latest_promoted", None)
                if callable(latest):
                    # An old short key is usable only for its recorded physical target.
                    before = latest(dataset)
                    if before is None or before.target_fqn != physical:
                        return None
                    short = self.certification_store.get_certification(dataset, consumer_class)
                    return short if latest(dataset) == before else None
                return None
            return self.certification_store.get_certification(dataset, consumer_class)
        except Exception:
            return None

    @staticmethod
    def _rekeyed(certification, dataset: str):
        """A copy of ``certification`` under ``dataset``, whatever type the store returns."""
        if is_dataclass(certification):
            return replace(certification, dataset=dataset)
        clone = copy.copy(certification)
        clone.dataset = dataset
        return clone

    def _physical_dataset(self, dataset: str) -> str:
        """The name certified publication records a model's ``schema.table`` under.

        The resolver reads a two-part table in the engine's catalog, and publication
        records the run under that same three-part name. Looking up the bare name
        alone found nothing on Databricks, so ``warn``/``enforce`` refused every
        certified table as MISSING.
        """
        catalog = getattr(self.core, "db", None)
        parts = dataset.replace("`", "").split(".")
        if not isinstance(catalog, str) or not catalog.strip("`") or len(parts) != 2:
            return dataset
        return ".".join([catalog.strip("`"), *parts])

    @staticmethod
    def _recommended_certification_action(datasets: tuple[str, ...]) -> str:
        target = ", ".join(datasets) if datasets else "the semantic model dependencies"
        return f"Contact the data owner to certify {target}"

    @staticmethod
    def _semantic_definition_comment(
        model_key: str,
        mode: str,
        certifications: tuple[Any, ...],
    ) -> str:
        def safe(value: str) -> str:
            return value.replace("\n", " ").replace("\r", " ")

        parts = [f"model={safe(model_key)}", f"mode={safe(mode)}"]
        if not certifications:
            parts.append("dependency(status=unresolved, reason=no_resolved_dependencies)")
        for certification in certifications:
            if certification is None:
                parts.append(
                    f"dependency(dataset={safe(model_key)}, status=unresolved)"
                )
                continue

            dep_parts = [
                f"dataset={safe(certification.dataset)}",
                f"status={safe(certification.status)}",
            ]
            if certification.contract_version:
                dep_parts.append(
                    f"contract_version={safe(certification.contract_version)}"
                )
            if certification.definition_hash:
                dep_parts.append(
                    f"definition_hash={safe(certification.definition_hash)}"
                )
            parts.append("dependency(" + ", ".join(dep_parts) + ")")

        return "-- skifer semantic definition: " + "; ".join(parts)

    def _resolve_view_schema(self) -> str:
        """
        Résout le schéma cible pour les vues sémantiques.
        Lit semantic_views_schema depuis config.yaml (+ suffix sandbox si applicable).
        Fallback sur 'semantic_views' avec warning.
        """
        return self._validated_view_schema(warn_on_fallback=True)

    def _validated_view_schema(self, *, warn_on_fallback: bool = False) -> str:
        env = getattr(self.core, "env", "DEV").lower()
        config = getattr(self.core, "config", {})

        env = self._environment_key(config, env)
        base_schema = (
            config
            .get("environments", {})
            .get(env) or {}
        ).get("semantic_views_schema")

        if base_schema is not None and (not isinstance(base_schema, str) or not base_schema):
            raise ValueError(f"Invalid target_schema: {base_schema!r}")
        if base_schema is None and not warn_on_fallback:
            base_schema = "semantic_views"

        if not base_schema:
            print(
                f"⚠️  [SemanticEngine] 'semantic_views_schema' non configuré pour "
                f"l'env '{env.upper()}'. Fallback sur 'semantic_views'. "
                f"Ajoutez cette clé dans config.yaml pour personnaliser."
            )
            base_schema = "semantic_views"

        suffix = getattr(self.core, "schema_suffix", "")
        target_schema = f"{base_schema}{suffix}"
        if not _SAFE_IDENTIFIER.fullmatch(target_schema):
            raise ValueError(f"Invalid target_schema: {target_schema!r}")
        return f"{base_schema}{suffix}"

    # ------------------------------------------------------------------
    # Context LLM (rétro-compatibilité + usage interne agent)
    # ------------------------------------------------------------------

    def get_llm_context(self, model_key: str) -> str:
        """
        Génère un JSON lisible du contexte sémantique d'un modèle,
        conçu pour être injecté dans un prompt LLM.

        Masque le SQL et les filtres inline — expose uniquement les noms
        et descriptions des dimensions et métriques.

        Args:
            model_key: Clé du modèle (ex: "kpi_orders.erp").

        Returns:
            Chaîne JSON formatée.
        """
        import json

        model = self._get_model(model_key)

        ctx = {
            "model_key": model_key,
            "description": model.get("description", ""),
            "available_dimensions": [
                {
                    "name": d["name"],
                    "type": d.get("type", "string"),
                    "description": d.get("description", ""),
                }
                for d in model.get("dimensions", [])
            ],
            "available_metrics": [
                {
                    "name": m["name"],
                    "description": m.get("description", ""),
                }
                for m in model.get("metrics", [])
            ],
        }
        return json.dumps(ctx, indent=2, ensure_ascii=False)

    # ------------------------------------------------------------------
    # Mise à jour catalogue (utilisé par SemanticBuilder)
    # ------------------------------------------------------------------

    @staticmethod
    def update_catalog(output_dir: str, new_entry: dict) -> None:
        """
        Met à jour semantic_catalog.yaml avec un nouveau modèle.
        Si le modèle existe déjà (même clé), il est remplacé.

        Args:
            output_dir: Répertoire semantic_models/.
            new_entry:  Dict catalogue du nouveau modèle.
        """
        catalog_path = os.path.join(output_dir, "semantic_catalog.yaml")

        if os.path.exists(catalog_path):
            with open(catalog_path, encoding="utf-8") as f:
                catalog = yaml.safe_load(f) or {"models": []}
        else:
            catalog = {"models": []}

        # Remplacer ou ajouter
        catalog["models"] = [
            m for m in catalog["models"] if m.get("key") != new_entry["key"]
        ]
        catalog["models"].append(new_entry)

        # Trier par clé pour la lisibilité
        catalog["models"].sort(key=lambda m: m["key"])
        catalog["_generated_at"] = datetime.datetime.now().isoformat()
        catalog["_total_models"] = len(catalog["models"])

        os.makedirs(output_dir, exist_ok=True)
        with open(catalog_path, "w", encoding="utf-8") as f:
            yaml.dump(catalog, f, allow_unicode=True, sort_keys=False)
