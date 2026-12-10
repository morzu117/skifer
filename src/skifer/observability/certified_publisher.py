"""Optional governed publication contract (Plan 49.10)."""

from __future__ import annotations

from threading import Lock
from typing import Any, Protocol, Sequence
from uuid import UUID

from skifer.observability.certification import ContractDefinition
from skifer.observability.certification_store import CertificationStore
from skifer.observability.checks import CheckResult
from skifer.observability.publication import (
    PublicationRun,
    RunState,
    promote_staging,
    stage_dataframe,
    start_publication_run,
)
from skifer.observability.quarantine import QuarantineResult, quarantine_staging


class ConcurrentPublicationConflict(RuntimeError):
    """The target's last promoted run differs from the caller's expectation."""

    def __init__(self) -> None:
        super().__init__("Concurrent publication conflict")


class CertifiedPublisher(Protocol):
    """Publisher-owned namespaces retain quarantine snapshots and release consumed stages."""

    @property
    def atomic(self) -> bool:
        """Whether target replacement and definitive certification commit together."""
        ...

    @property
    def staging_schema(self) -> str: ...

    @property
    def quarantine_schema(self) -> str: ...

    def stage(
        self, source: Any, target_fqn: str, definition: ContractDefinition, run_id: str
    ) -> PublicationRun:
        """Stage a fresh run. Once validated, its staging contents are immutable."""
        ...

    def commit_validated(
        self,
        run: PublicationRun,
        validation: ContractDefinition,
        expected_previous: str | None,
    ) -> PublicationRun:
        """Promote and register once, using persisted validation for this run and definition.

        expected_previous identifies the last promoted run, or None for a first
        publication. Replaying a completed commit must never replace a target again.
        """
        ...

    def quarantine(
        self,
        run: PublicationRun,
        definition: ContractDefinition,
        results: Sequence[CheckResult],
    ) -> QuarantineResult: ...


class SparkCertifiedPublisher:
    """Historical two-write profile. Independent Spark writers require external serialization.

    The legacy helpers create the namespaces on first write, keep the staged
    table for recovery, and drop it after promotion or successful quarantine.
    Quarantine snapshots remain available to the operator.
    """

    atomic = False
    staging_schema = "_skifer_staging"
    quarantine_schema = "_skifer_quarantine"
    _lock = Lock()

    def __init__(self, backend, store: CertificationStore):
        self.backend = backend
        self.store = store

    def stage(self, source, target_fqn, definition, run_id):
        with self._lock:
            if self.store.get_run(str(UUID(run_id))) is not None:
                raise ValueError("Publication run already exists.")
            run = start_publication_run(target_fqn, definition, self.store, run_id)
            return stage_dataframe(self.backend, run, definition, self.store, source)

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
            if current.state != RunState.PROMOTED.value:
                latest = self.store.get_latest_promoted(run.target_fqn)
                if (latest.run_id if latest else None) != expected_previous:
                    raise ConcurrentPublicationConflict()
            return promote_staging(self.backend, run, validation, self.store)

    def quarantine(self, run, definition, results):
        with self._lock:
            if self._stored_run(run, definition).state != RunState.STAGED.value:
                raise ValueError("Quarantine requires a staged publication run.")
            return quarantine_staging(
                self.backend, run, definition, self.store, results
            )
