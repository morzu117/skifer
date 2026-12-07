"""Narrow backend ports used by governance Delta stores."""

from __future__ import annotations

from typing import Protocol


class CertificationStoreBackend(Protocol):
    """Persistence primitives for certification contracts and runs."""

    def append_certification_contract(self, schema: str, row: dict) -> None: ...

    def get_certification_contract(
        self, schema: str, contract_id: str, version: str
    ) -> dict | None: ...

    def get_certification_contract_by_hash(
        self, schema: str, contract_id: str, definition_hash: str
    ) -> dict | None: ...

    def append_certification_run(self, schema: str, row: dict) -> None: ...

    def append_certification_check(self, schema: str, row: dict) -> None: ...

    def append_certification_validation(self, schema: str, row: dict) -> None: ...

    def get_certification_run(self, schema: str, run_id: str) -> dict | None: ...

    def get_latest_certification_promotion(
        self, schema: str, dataset: str
    ) -> dict | None: ...

    def list_certification_history(
        self, schema: str, dataset: str, limit: int = 50
    ) -> list[dict]: ...

    def get_certification_check_results(
        self, schema: str, run_id: str
    ) -> list[dict]: ...

    def get_certification_validation_records(
        self, schema: str, run_id: str
    ) -> list[dict]: ...


class IncidentStoreBackend(Protocol):
    """Persistence primitives for governed incidents."""

    def upsert_incident(self, schema: str, row: dict) -> None: ...

    def get_open_incident(
        self, schema: str, target_fqn: str, check_name: str
    ) -> dict | None: ...

    def list_open_incidents(self, schema: str, target_fqn: str) -> list[dict]: ...

    def get_incident(self, schema: str, incident_id: str) -> dict | None: ...

    def list_incidents(
        self,
        schema: str,
        *,
        status: str | None = None,
        target_fqn: str | None = None,
        limit: int = 50,
    ) -> list[dict]: ...


class UsageEventStoreBackend(Protocol):
    """Persistence primitives for semantic usage events."""

    def append_semantic_usage_event(self, schema: str, row: dict) -> None: ...

    def list_semantic_usage_events(
        self,
        schema: str,
        *,
        environment: str | None = None,
        consumer_class: str | None = None,
        since: str | None = None,
        until: str | None = None,
        limit: int | None = None,
    ) -> list[dict]: ...


class CandidateStoreBackend(Protocol):
    """Persistence primitives for metric candidates and their history."""

    def upsert_metric_candidate(self, schema: str, row: dict) -> None: ...

    def get_metric_candidate(
        self,
        schema: str,
        *,
        candidate_id: str | None = None,
        fingerprint: str | None = None,
    ) -> dict | None: ...

    def list_metric_candidates(
        self, schema: str, *, state: str | None = None, limit: int | None = None
    ) -> list[dict]: ...

    def append_candidate_row(
        self, schema: str, table: str, row: dict, id_column: str
    ) -> None: ...

    def list_candidate_rows(
        self,
        schema: str,
        table: str,
        *,
        since: str | None = None,
        until: str | None = None,
        limit: int | None = None,
        **filters: str,
    ) -> list[dict]: ...


class KnowledgeStoreBackend(Protocol):
    """Persistence primitives for knowledge graph rows."""

    def upsert_knowledge_rows(
        self, schema: str, table: str, rows: list[dict], id_column: str
    ) -> None: ...

    def ensure_knowledge_columns(self, schema: str, table: str) -> list[str]: ...

    def list_knowledge_rows(
        self, schema: str, table: str, **filters: str
    ) -> list[dict]: ...
