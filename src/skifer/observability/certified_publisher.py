"""Optional governed publication contract (Plan 49.10)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from threading import Lock
from typing import Any, Protocol, Sequence
from uuid import UUID

from skifer.core.authoring_policy import authoring_run_boundary, enforce_authoring, resolve_allow_raw_sql
from skifer.core.ir import ParsedSchema
from skifer.core.sql_compiler import compile_select, quote_fqn
from skifer.observability import checks
from skifer.observability.best_effort import warn_best_effort
from skifer.observability.certification import publication_definition
from skifer.observability.contracts import ContractExtractor
from skifer.observability.monitor import MonitorReport
from skifer.observability.certification import ContractDefinition
from skifer.observability.certification_store import CertificationStore
from skifer.observability.checks import CheckResult
from skifer.observability.publication import (
    PublicationCoordinator,
    PublicationResult,
    persist_validation_report,
    PublicationRun,
    RunState,
    promote_staging,
    stage_dataframe,
    staging_table_for_run,
    start_publication_run,
)
from skifer.observability.quarantine import QuarantineResult, quarantine_staging


class ConcurrentPublicationConflict(RuntimeError):
    """The target's last promoted run differs from the caller's expectation."""

    def __init__(self) -> None:
        super().__init__("Concurrent publication conflict")


class PortablePublicationChecks:
    """The monitor for this profile is a SQL connector with bounded row reads."""

    require = staticmethod(checks.require_portable_checks)

    @staticmethod
    def evaluate(monitor, contracts, fqn, allow_raw_sql):
        return MonitorReport(fqn, [
            checks.evaluate_with_connector(contract, monitor, fqn) for contract in contracts
        ])


class SparkPublicationChecks:
    """Checks implemented by the historical DataMonitor."""

    supported = frozenset({
        checks.NullCheck, checks.UniqueCheck, checks.TypeCheck, checks.FilterInvariantCheck,
        checks.FreshnessCheck, checks.DataFreshnessCheck, checks.LoadFreshnessCheck,
        checks.VolumeCheck, checks.VolumeVariationCheck, checks.SchemaDriftCheck,
        checks.CustomSqlCheck, checks.ViolationCountCheck,
        checks.RowsPerEntityPeriodCheck,
        checks.ExpectedEntitiesCheck,
    })

    @classmethod
    def require(cls, contracts):
        for contract in contracts:
            if type(contract) not in cls.supported:
                name = getattr(contract, "name", None) or type(contract).__name__
                raise ValueError(f"Certified publication does not support check '{name}'")

    @staticmethod
    def evaluate(monitor, contracts, fqn, allow_raw_sql):
        return monitor.check_table(fqn, contracts, allow_raw_sql=allow_raw_sql)


class CertifiedPublisher(Protocol):
    """Publisher-owned namespaces retain quarantine snapshots and release consumed stages."""

    check_profile: type[PortablePublicationChecks] | type[SparkPublicationChecks]
    environment: Mapping
    supports_delta_sink: bool

    @property
    def atomic(self) -> bool:
        """Whether target replacement and definitive certification commit together."""
        ...

    @property
    def concurrent_writers(self) -> bool:
        """Whether independent writers arbitrate the predecessor without external locking."""
        ...

    @property
    def staging_schema(self) -> str: ...

    @property
    def quarantine_schema(self) -> str: ...

    def require_store(self, store: CertificationStore) -> None:
        """Raise ValueError without side effects if this store cannot certify the publication."""
        ...

    def stage(
        self, source: Any, target_fqn: str, definition: ContractDefinition, run_id: str
    ) -> PublicationRun:
        """Stage a fresh run. Once validated, its staging contents are immutable."""
        ...

    def discard_staging(self, run: PublicationRun) -> None:
        """Remove only this run's staging table, including on repeated calls."""
        ...

    def commit_validated(
        self,
        run: PublicationRun,
        validation: ContractDefinition,
        expected_previous: str | None,
    ) -> PublicationRun:
        """Promote and register once, using persisted validation for this run and definition.

        expected_previous identifies the last promoted run, or None for a first
        publication. A replay must match the committed predecessor or raise
        ConcurrentPublicationConflict. A matching replay never replaces the target.
        """
        ...

    def quarantine(
        self,
        run: PublicationRun,
        definition: ContractDefinition,
        results: Sequence[CheckResult],
    ) -> QuarantineResult: ...


class _PromotionStore:
    """Bind the predecessor to the definitive event and check ownership on each evidence read."""

    def __init__(self, store, expected_previous):
        self.store = store
        self.expected_previous = expected_previous

    def get_run(self, run_id):
        return self.store.get_run(run_id)

    def append_run_event(self, event):
        if event.state == RunState.PROMOTED.value:
            # One durable write for the certificate and its replay precondition.
            event = replace(event, event_id=f"{event.event_id}:after:{self.expected_previous}")
        self.store.append_run_event(event)

    @staticmethod
    def _owned(records, run_id):
        if any(record.run_id != run_id for record in records):
            raise ValueError("Validation belongs to another run")
        return records

    def get_validation_records(self, run_id):
        return self._owned(self.store.get_validation_records(run_id), run_id)

    def get_check_results(self, run_id):
        return self._owned(self.store.get_check_results(run_id), run_id)


def _committed_predecessor(store, event):
    prefix = f"{event.run_id}:PROMOTED:after:"
    if event.event_id.startswith(prefix):
        predecessor = event.event_id[len(prefix):]
        return None if predecessor == "None" else predecessor

    # Older events predate the explicit predecessor. History is newest first.
    limit = 50
    while True:
        history = store.list_history(event.target_fqn, limit)
        found = False
        for entry in history:
            if found and entry.state == RunState.PROMOTED.value:
                return entry.run_id
            found = entry.event_id == event.event_id or found
        if len(history) < limit:
            if found:
                return None
            raise ConcurrentPublicationConflict()
        limit *= 2


class SparkCertifiedPublisher:
    """Historical two-write profile. Independent Spark writers require external serialization.

    The lock is process-local.
    The legacy helpers create the namespaces on first write, keep the staged
    table for recovery, and drop it after promotion or successful quarantine.
    Quarantine snapshots remain available to the operator.
    """

    check_profile = SparkPublicationChecks
    supports_delta_sink = True
    engine = None

    @property
    def environment(self):
        return self.engine.context.env_config() if self.engine is not None else {}

    @classmethod
    def from_engine(cls, engine):
        """Use the engine's configured environment, transformations and source resolution."""
        publisher = cls(engine._get_backend(), engine.certification_store)
        publisher.engine = engine
        return publisher

    atomic = False
    concurrent_writers = False
    staging_schema = "_skifer_staging"
    quarantine_schema = "_skifer_quarantine"
    _lock = Lock()

    def __init__(self, backend, store: CertificationStore):
        self.backend = backend
        self.store = store

    def require_store(self, store: CertificationStore) -> None:
        if store is not self.store:
            raise ValueError("Certified publication requires the publisher's certification store.")

    def stage(self, source, target_fqn, definition, run_id):
        with self._lock:
            if self.store.get_run(str(UUID(run_id))) is not None:
                raise ValueError("Publication run already exists.")
            if isinstance(source, ParsedSchema):
                if self.engine is not None:
                    source = self.engine.process_schema(source.raw)
                else:
                    from skifer.core.calendar import check_calendar_table_types
                    from skifer.core.sql_compiler import compile_join_checks

                    check_calendar_table_types(source, lambda name: self.backend.list_column_types(quote_fqn(name)))

                    for join, side, sql in compile_join_checks(source):
                        join.verify_count(side, self.backend.sql(sql).first()[0])
                    source = self.backend.sql(compile_select(source))
            run = start_publication_run(target_fqn, definition, self.store, run_id)
            return stage_dataframe(self.backend, run, definition, self.store, source)

    def discard_staging(self, run: PublicationRun) -> None:
        if run.staging_fqn != staging_table_for_run(run.target_fqn, str(UUID(run.run_id))):
            raise ValueError("Staging table does not belong to this publication run.")
        # The legacy drop helper suppresses backend failures. Surface them to the caller.
        self.backend.execute_sql(f"DROP TABLE IF EXISTS {quote_fqn(run.staging_fqn)}")

    def _stored_run(self, run, definition):
        current = self.store.get_run(run.run_id)
        if current is None or (
            current.target_fqn,
            current.staging_fqn,
            current.contract_id,
            current.contract_version,
            current.definition_hash,
        ) != (
            run.target_fqn,
            run.staging_fqn,
            definition.contract_id,
            definition.contract_version,
            definition.definition_hash,
        ):
            raise ValueError(
                "Publication run identity does not match stored validation."
            )
        return current

    def commit_validated(self, run, validation, expected_previous):
        with self._lock:
            current = self._stored_run(run, validation)
            if current.state == RunState.PROMOTED.value:
                if _committed_predecessor(self.store, current) != expected_previous:
                    raise ConcurrentPublicationConflict()
            else:
                latest = self.store.get_latest_promoted(run.target_fqn)
                if (latest.run_id if latest else None) != expected_previous:
                    raise ConcurrentPublicationConflict()
            return promote_staging(
                self.backend, run, validation, _PromotionStore(self.store, expected_previous)
            )

    def quarantine(self, run, definition, results):
        with self._lock:
            if self._stored_run(run, definition).state != RunState.STAGED.value:
                raise ValueError("Quarantine requires a staged publication run.")
            return quarantine_staging(
                self.backend, run, definition, self.store, results
            )


def _preflight_policies(parsed: ParsedSchema, publisher: CertifiedPublisher) -> bool:
    environment = publisher.environment
    if environment.get("classification_propagation") == "strict":
        raise ValueError("Certified publication does not support check 'classification_propagation: strict'")
    alerts = environment.get("alerts") or {}
    channels = ("webhook_url", "slack_webhook", "msteams_webhook", "google_chat_webhook", "email")
    if any(alerts.get(channel) for channel in channels):
        raise ValueError("Certified publication does not support check 'alerts'")
    if environment.get("uc_certification_tags"):
        raise ValueError("Certified publication does not support check 'uc_certification_tags'")
    materialization = (parsed.materialization or {}).get("type", "table")
    if materialization != "table":
        raise ValueError(f"Certified publication does not support check '{materialization}'")
    if parsed.sink:
        sink_type = parsed.sink.get("type")
        if sink_type != "delta" or publisher.supports_delta_sink is not True:
            raise ValueError(f"Certified publication does not support check 'sink: {sink_type}'")
        if "table" in parsed.sink or "schema" in parsed.sink:
            raise ValueError("Certified publication does not support check 'sink target override'")
    allow_raw_sql = resolve_allow_raw_sql(environment)
    enforce_authoring(parsed, allow_raw_sql=allow_raw_sql)
    return allow_raw_sql


@authoring_run_boundary
@checks._collect_publication_counts()
def publish_certified(
    parsed: ParsedSchema, *, target_fqn: str, run_id: str, publisher: CertifiedPublisher,
    monitor, store: CertificationStore,
) -> PublicationResult:
    """Validate a versioned product on its immutable stage before publishing it."""
    if isinstance(publisher, SparkCertifiedPublisher):
        resolver = publisher.engine._interpreter.certificate_source if publisher.engine is not None else None
        definition = publication_definition(parsed, publisher.backend, dialect="databricks", store=store, resolve=resolver)
    else:
        reader = getattr(publisher, "monitor", None)
        definition = publication_definition(
            parsed, reader if reader is not None else monitor, store=store,
            resolve=getattr(reader, "resolve_fqn", None),
        )
    allow_raw_sql = _preflight_policies(parsed, publisher)
    contracts = ContractExtractor().extract(parsed.raw, allow_raw_sql=allow_raw_sql, _warn_legacy=False)
    profile = publisher.check_profile
    profile.require(contracts)
    if monitor is None or store is None:
        raise ValueError("Certified publication requires a monitor and certification store.")
    publisher.require_store(store)
    target_fqn = target_fqn.replace("`", "")
    previous = store.get_latest_promoted(target_fqn)
    expected_previous = previous.run_id if previous else None
    coordinator = PublicationCoordinator(None, monitor, store)
    if not isinstance(publisher, SparkCertifiedPublisher):
        from skifer.core.pipeline import check_calendar_inputs, check_join_cardinality

        reader = getattr(publisher, "monitor", monitor)
        check_calendar_inputs(parsed, reader)
        check_join_cardinality(parsed, reader, allow_raw_sql)
    run = publisher.stage(parsed, target_fqn, definition, run_id)
    try:
        expected = [(contract, contract.severity) for contract in contracts]
        report = profile.evaluate(monitor, contracts, run.staging_fqn, allow_raw_sql)
        if report.table != run.staging_fqn or [(r.contract, r.severity) for r in report.results] != expected:
            raise ValueError(f"Validation incomplete for run '{run_id}': report differs from expected checks.")
        persist_validation_report(report, store, run, definition)
        return coordinator.finish_validation(
            run, definition, report, publisher=publisher, expected_previous=expected_previous
        )
    except Exception:
        try:
            publisher.discard_staging(run)
        except Exception as cleanup_error:
            warn_best_effort(type(cleanup_error).__name__)
        raise
