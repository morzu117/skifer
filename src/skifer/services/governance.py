"""Transport-neutral reads over the existing certification store."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
import inspect
import json
from threading import Lock
from typing import TYPE_CHECKING, Any

from skifer.core.ir import ParsedSchema
from skifer.observability.certification import (
    ContractDefinition,
    ContractDiff,
    diff_contracts,
    schema_from_definition,
)
from skifer.observability.certification_store import Certification, RunEvent
from skifer.observability.checks import CheckStatus
from skifer.observability.metadata_store import (
    ColumnRecord,
    ImpactReport,
    MetadataStore,
    MetadataRegistryQuery,
)
from skifer.semantic.atlas_manifest import control_totals_for_run
from skifer.services.context import (
    InvalidRequest,
    LimitExceeded,
    SCOPE_CONTROL_TOTALS_READ,
    HARD_MAX_PAGE_SIZE,
    RequestContext,
    ResourceNotFound,
    ResourceUnavailable,
    SCOPE_CONTRACTS_READ,
    SCOPE_LINEAGE_READ,
    require_scope,
)
from skifer.services.serialization import row_to_json, to_json_value

if TYPE_CHECKING:
    from skifer.agentic.data_service import CertificationView, ContractView


class VerificationBudgetExhausted(LimitExceeded):
    code = "verification_budget_exhausted"


class ObservationTooLarge(InvalidRequest):
    """The submitted observation exceeds the byte or entity limit."""


@dataclass(frozen=True)
class ContractVersionView:
    contract_id: str
    versions: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {"contract_id": self.contract_id, "versions": list(self.versions)}


@dataclass(frozen=True)
class DataProductView:
    data_product_id: str
    latest_version: str | None
    owner: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "data_product_id": self.data_product_id,
            "latest_version": self.latest_version,
            "owner": self.owner,
        }


@dataclass(frozen=True)
class QuarantineView:
    dataset: str
    rows: tuple[dict[str, Any], ...]
    truncated: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "rows": [dict(row) for row in self.rows],
            "truncated": self.truncated,
        }


@dataclass(frozen=True)
class RunOutcomeView:
    run_id: str
    state: str
    target_fqn: str | None
    quarantine_fqn: str | None
    checks_passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "state": self.state,
            "target_fqn": self.target_fqn,
            "quarantine_fqn": self.quarantine_fqn,
            "checks_passed": self.checks_passed,
        }


@dataclass(frozen=True)
class RegistryColumnSearchView:
    target_fqn: str
    column: ColumnRecord

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_fqn": self.target_fqn,
            "column": {
                "name": self.column.name,
                "logical_type": self.column.logical_type,
                "classification": self.column.classification,
                "description": self.column.description,
                "sources": list(self.column.sources),
            },
        }


def parse_observed_counts(payload: bytes | bytearray):
    """Decode observations without reflecting input or collapsing duplicate entities."""
    def unique_keys(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError
        return result

    try:
        return json.loads(payload, object_pairs_hook=unique_keys)
    except (ValueError, RecursionError):
        raise InvalidRequest("Expected a JSON mapping with unique entity names.") from None


class GovernanceService:
    """Governed, allowlisted access to certification data."""

    def __init__(
        self,
        certification_store,
        *,
        metadata_store: MetadataStore | None = None,
        metadata_registry_query: MetadataRegistryQuery | None = None,
        max_rows: int = HARD_MAX_PAGE_SIZE,
    ):
        if not isinstance(max_rows, int) or isinstance(max_rows, bool) or max_rows < 1:
            raise ValueError("max_rows must be a positive integer.")
        self._store = certification_store
        self._metadata_store = metadata_store
        self._registry = metadata_registry_query or (
            MetadataRegistryQuery(metadata_store) if metadata_store is not None else None
        )
        self._max_rows = min(max_rows, HARD_MAX_PAGE_SIZE)
        self._verification_attempts: dict[tuple[str, str, str], int] = {}
        self._verification_lock = Lock()

    def versions(
        self, ctx: RequestContext, contract_id: str
    ) -> ContractVersionView:
        """List versions when the injected certification store supports discovery."""
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("list_contract_versions", "contract version discovery")
        versions = reader(contract_id)
        if not isinstance(versions, (list, tuple)) or not all(
            isinstance(version, str) for version in versions
        ):
            raise ResourceUnavailable(
                "The certification store returned invalid contract versions."
            )
        return ContractVersionView(contract_id, tuple(versions))

    def list_data_products(self, ctx: RequestContext) -> list[DataProductView]:
        """List products when the injected certification store supports discovery."""
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("list_data_products", "data product discovery")
        products = reader()
        if not isinstance(products, (list, tuple)) or not all(
            isinstance(product, DataProductView) for product in products
        ):
            raise ResourceUnavailable(
                "The certification store returned invalid data products."
            )
        return list(products)

    def get_data_product(
        self, ctx: RequestContext, data_product_id: str
    ) -> DataProductView:
        """Read one product when the injected store supports product discovery."""
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("get_data_product", "data product reads")
        product = reader(data_product_id)
        if product is None:
            raise ResourceNotFound(f"Data product '{data_product_id}' was not found.")
        if not isinstance(product, DataProductView):
            raise ResourceUnavailable(
                "The certification store returned an invalid data product."
            )
        return product

    def dictionary(self, ctx: RequestContext, dataset: str) -> dict[str, Any]:
        """Return the allowlisted columns of one registry dataset."""
        require_scope(ctx, SCOPE_LINEAGE_READ)
        if self._metadata_store is None:
            raise ResourceUnavailable("The metadata registry is unavailable.")
        record = self._metadata_store.get(dataset)
        if record is None:
            raise ResourceNotFound(f"Dataset '{dataset}' was not found.")
        return {
            "target_fqn": record.target_fqn,
            "columns": [
                {
                    "name": column.name,
                    "logical_type": column.logical_type,
                    "classification": column.classification,
                    "description": column.description,
                    "sources": list(column.sources),
                }
                for column in sorted(record.columns, key=lambda item: item.name)
            ],
        }

    def get_contract(
        self, ctx: RequestContext, contract_id: str, version: str
    ) -> ContractView:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("get_contract", "governed contract reads")
        definition = reader(contract_id, version)
        if definition is None:
            raise ResourceNotFound(
                f"Contract '{contract_id}' version '{version}' was not found."
            )
        if not isinstance(definition, ContractDefinition):
            raise ResourceUnavailable("The certification store returned an invalid contract.")
        return _contract_view(definition)

    def list_certification_history(
        self, ctx: RequestContext, dataset: str, limit: int = 50
    ) -> list[dict[str, Any]]:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("list_history", "certification history reads")
        events = reader(dataset, limit=limit)
        if not isinstance(events, (list, tuple)) or not all(
            isinstance(event, RunEvent) for event in events
        ):
            raise ResourceUnavailable(
                "The certification store returned invalid certification history."
            )
        return [_run_event_dict(event) for event in events]

    def get_certification(
        self, ctx: RequestContext, dataset: str
    ) -> CertificationView:
        from skifer.agentic.data_service import CertificationView

        require_scope(ctx, SCOPE_CONTRACTS_READ)
        reader = self._reader("get_certification", "certification reads")
        certification = reader(dataset, consumer_class=ctx.consumer_class)
        if not isinstance(certification, Certification):
            raise ResourceUnavailable(
                "The certification store returned an invalid certification."
            )
        return CertificationView(
            dataset=certification.dataset,
            consumer_class=certification.consumer_class,
            status=certification.status,
            contract_version=certification.contract_version,
            definition_hash=certification.definition_hash,
            certified_at=_datetime_text(certification.certified_at, "certified_at"),
            checks_passed=certification.checks_passed,
        )

    def _promoted_population(self, dataset: str) -> tuple[RunEvent, tuple[str, ...]]:
        # Pin the population, counts and timestamp to the same promotion.
        try:
            run = self._store.get_latest_promoted(dataset)
            if run is None or run.dataset != dataset or run.state != "PROMOTED":
                raise ValueError
            definition = self._store.get_contract_by_hash(run.contract_id, run.definition_hash)
            population = schema_from_definition(definition).contract_completeness
            if population is None or run.occurred_at.utcoffset() is None:
                raise ValueError
            return run, population.expected_entities
        except Exception:
            # Store and decoder exceptions can contain private values.
            raise ResourceUnavailable("Certified control totals unavailable.") from None

    def _read_totals(self, run: RunEvent, entities: tuple[str, ...]) -> dict[str, int]:
        try:
            return control_totals_for_run(self._store, run, entities)
        except Exception:
            raise ResourceUnavailable("Certified control totals unavailable.") from None

    def get_control_totals(self, ctx: RequestContext, dataset: str) -> dict[str, int]:
        require_scope(ctx, SCOPE_CONTROL_TOTALS_READ)
        run, entities = self._promoted_population(dataset)
        return self._read_totals(run, entities)

    def verify_control_totals(self, ctx: RequestContext, dataset: str, observed: Mapping) -> dict:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        if not isinstance(observed, Mapping):
            raise InvalidRequest("Expected a mapping of entities to non-negative integer counts.")
        run, entities = self._promoted_population(dataset)
        if len(observed) > len(entities):
            raise ObservationTooLarge("Too many observed entities.")
        if any(
            not isinstance(entity, str) or type(count) is not int or count < 0
            for entity, count in observed.items()
        ):
            raise InvalidRequest("Expected a mapping of entities to non-negative integer counts.")
        if observed.keys() - entities:
            raise InvalidRequest("Observation contains an undeclared entity.")

        key = (ctx.subject, dataset, run.run_id)
        with self._verification_lock:
            attempts = self._verification_attempts.get(key, 0)
            if attempts >= 5:
                raise VerificationBudgetExhausted("Verification budget exhausted.")
            self._verification_attempts[key] = attempts + 1

        totals = self._read_totals(run, entities)
        complete = True
        for entity, total in totals.items():
            # Evaluate every entity, including missing observations and later mismatches.
            complete &= observed.get(entity) == total
        return {"dataset": dataset, "verdict": "complete" if complete else "partial",
                "certified_at": run.occurred_at.isoformat()}

    def read_quarantine(
        self, ctx: RequestContext, dataset: str, limit: int = 50
    ) -> QuarantineView:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be a positive integer.")
        row_limit = min(limit, self._max_rows)
        reader = self._reader("read_quarantine", "quarantine reads")
        result = _read_with_optional_limit(reader, dataset, row_limit + 1)
        rows = _bounded_rows(result, row_limit + 1)
        return QuarantineView(
            dataset=dataset,
            rows=tuple(row_to_json(row, index) for index, row in enumerate(rows[:row_limit])),
            truncated=len(rows) > row_limit,
        )

    def get_run(self, ctx: RequestContext, run_id: str) -> RunOutcomeView | None:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        run_reader = self._reader("get_run", "certification run reads")
        run = run_reader(run_id)
        if run is None:
            return None
        if not isinstance(run, RunEvent):
            raise ResourceUnavailable("The certification store returned an invalid run.")
        results_reader = self._reader("get_check_results", "certification check reads")
        results = results_reader(run_id)
        if not isinstance(results, (list, tuple)):
            raise ResourceUnavailable(
                "The certification store returned invalid check results."
            )
        checks_passed = not any(
            result.severity == "critical" and result.status is CheckStatus.FAIL
            for result in results
        )
        return RunOutcomeView(
            run_id=run.run_id,
            state=run.state,
            target_fqn=run.target_fqn,
            quarantine_fqn=getattr(run, "quarantine_fqn", None),
            checks_passed=checks_passed,
        )

    def diff_contracts(
        self, ctx: RequestContext, a: ParsedSchema, b: ParsedSchema
    ) -> ContractDiff:
        require_scope(ctx, SCOPE_CONTRACTS_READ)
        return diff_contracts(a, b)

    def registry_upstream(
        self, ctx: RequestContext, fqn: str, column: str
    ) -> list[dict]:
        require_scope(ctx, SCOPE_LINEAGE_READ)
        return [_lineage_edge_dict(edge) for edge in self._registry_query().upstream(fqn, column)]

    def registry_downstream(
        self, ctx: RequestContext, fqn: str, column: str
    ) -> list[dict]:
        require_scope(ctx, SCOPE_LINEAGE_READ)
        return [
            _lineage_edge_dict(edge)
            for edge in self._registry_query().downstream(fqn, column)
        ]

    def registry_impact(self, ctx: RequestContext, fqn: str) -> ImpactReport:
        require_scope(ctx, SCOPE_LINEAGE_READ)
        return self._registry_query().impact(fqn)

    def registry_search_columns(self, ctx: RequestContext, text: str) -> list[dict]:
        require_scope(ctx, SCOPE_LINEAGE_READ)
        return [
            RegistryColumnSearchView(target_fqn, column).to_dict()
            for target_fqn, column in self._registry_query().search_columns(text)
        ]

    def _reader(self, name: str, operation: str):
        if self._store is None:
            raise ResourceUnavailable("The certification store is unavailable.")
        reader = getattr(self._store, name, None)
        if reader is None or not callable(reader):
            raise ResourceUnavailable(
                f"The certification store does not support {operation}."
            )
        return reader

    def _registry_query(self) -> MetadataRegistryQuery:
        if self._registry is None:
            raise ResourceUnavailable("The metadata registry is unavailable.")
        return self._registry


def _read_with_optional_limit(reader, dataset: str, limit: int):
    try:
        inspect.signature(reader).bind(dataset, limit=limit)
    except (TypeError, ValueError):
        return reader(dataset)
    return reader(dataset, limit=limit)


def _bounded_rows(result: Any, fetch_limit: int) -> list[Any]:
    take = getattr(result, "take", None)
    if callable(take):
        rows = take(fetch_limit)
    else:
        collect = getattr(result, "collect", None)
        rows = collect() if callable(collect) else result
    if not isinstance(rows, (list, tuple)):
        try:
            rows = list(rows)
        except TypeError as exc:
            raise ResourceUnavailable(
                "The certification store returned invalid quarantine rows."
            ) from exc
    return list(rows[:fetch_limit])


def _contract_view(definition: ContractDefinition) -> ContractView:
    from skifer.agentic.data_service import (
        ContractFieldView,
        ContractSemanticView,
        ContractView,
    )

    try:
        payload = json.loads(definition.canonical_json)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ResourceUnavailable("The stored contract payload is invalid.") from exc
    if not isinstance(payload, dict):
        raise ResourceUnavailable("The stored contract payload is invalid.")
    contract = payload.get("contract", {})
    if not isinstance(contract, dict):
        raise ResourceUnavailable("The stored contract body is invalid.")
    output = contract.get("output", [])
    if not isinstance(output, list) or not all(isinstance(field, dict) for field in output):
        raise ResourceUnavailable("The stored contract output is invalid.")
    fields = tuple(
        ContractFieldView(
            name=_required_text(field.get("name"), "name"),
            logical_type=_optional_text(field.get("logical_type"), "logical_type"),
            required=_bool(field.get("required", False), "required"),
            unique=_bool(field.get("unique", False), "unique"),
            classification=_optional_text(field.get("classification"), "classification"),
            entity=_optional_text(field.get("entity"), "entity"),
        )
        for field in output
    )
    semantic_raw = payload.get("semantic")
    if semantic_raw is not None and not isinstance(semantic_raw, dict):
        raise ResourceUnavailable("The stored contract semantic block is invalid.")
    semantic = None
    if semantic_raw is not None:
        dimensions = semantic_raw.get("dimensions", [])
        if not isinstance(dimensions, (list, tuple)) or not all(
            isinstance(item, str) for item in dimensions
        ):
            raise ResourceUnavailable("Field 'dimensions' must be a list of text values.")
        semantic = ContractSemanticView(
            model_key=_optional_text(semantic_raw.get("model_key"), "model_key"),
            entity=_optional_text(semantic_raw.get("entity"), "entity"),
            default_time_dimension=_optional_text(
                semantic_raw.get("default_time_dimension"), "default_time_dimension"
            ),
            dimensions=tuple(dimensions),
        )
    grain = contract.get("grain", [])
    if not isinstance(grain, (list, tuple)) or not all(isinstance(item, str) for item in grain):
        raise ResourceUnavailable("Field 'grain' must be a list of text values.")
    return ContractView(
        contract_id=definition.contract_id,
        contract_version=definition.contract_version,
        definition_hash=definition.definition_hash,
        data_product_id=definition.data_product_id,
        owner=definition.owner,
        status=definition.status,
        created_at=_datetime_text(definition.created_at, "created_at"),
        grain=tuple(grain),
        output=fields,
        semantic=semantic,
    )


def _run_event_dict(event: RunEvent) -> dict[str, Any]:
    return {
        "event_id": event.event_id,
        "run_id": event.run_id,
        "dataset": event.dataset,
        "state": event.state,
        "contract_id": event.contract_id,
        "contract_version": event.contract_version,
        "definition_hash": event.definition_hash,
        "occurred_at": to_json_value(event.occurred_at, "occurred_at"),
        "target_fqn": event.target_fqn,
        "staging_fqn": event.staging_fqn,
        "quarantine_fqn": event.quarantine_fqn,
    }


def _lineage_edge_dict(edge) -> dict:
    return {
        "source_table": edge.source_table,
        "source_column": edge.source_column,
        "target_table": edge.target_table,
        "target_column": edge.target_column,
        "transformations": list(edge.transformations),
        "edge_type": edge.edge_type,
    }


def _required_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ResourceUnavailable(f"Field '{field_name}' must be non-empty text.")
    return value


def _optional_text(value: Any, field_name: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise ResourceUnavailable(f"Field '{field_name}' must be text or null.")
    return value


def _bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ResourceUnavailable(f"Field '{field_name}' must be boolean.")
    return value


def _datetime_text(value: datetime | None, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise ResourceUnavailable(f"Field '{field_name}' must be a datetime or null.")
    return value.isoformat()


__all__ = [
    "ContractVersionView",
    "DataProductView",
    "GovernanceService",
    "ImpactReport",
    "QuarantineView",
    "RegistryColumnSearchView",
    "RunOutcomeView",
]
