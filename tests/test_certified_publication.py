"""Staging identity tests for Plan 29 certified publication."""
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
from threading import Lock
from unittest.mock import patch
from uuid import uuid4

import json
import subprocess
import sys
import warnings

import skifer.observability.certification_store as certification_store
from skifer.observability.certified_conformance import CertifiedPublicationConformance
from skifer.observability.certified_publisher import SparkCertifiedPublisher
from skifer.core.ir import parse_to_ir
from skifer.observability.certification import ContractDefinition
from skifer.observability.certification import canonicalize_contract
from skifer.observability.certification_store import RunEvent, SqliteCertificationStore, StoredCheckResult
from skifer.observability.certification_store import ValidationRecord
from skifer.observability.monitor import MonitorReport
from skifer.observability.publication import PublicationCoordinator, PublicationResult
from skifer.observability.publication import PublicationRun
from skifer.observability.publication import RunState
from skifer.observability.publication import start_publication_run
from skifer.observability.publication import stage_dataframe
from skifer.observability.publication import promote_staging
from skifer.observability.publication import validate_staging
from skifer.observability.quarantine import quarantine_staging
from skifer.observability.quarantine import row_violation_predicates, validate_reserved_columns
from skifer.observability.checks import CheckResult, CheckStatus, ContractScope, NullCheck
from skifer.observability.checks import ViolationCountCheck
from skifer.core.spark_backend import SparkBackend
from datetime import datetime, timezone
import pytest
from tests.fakes.fake_backend import FakeBackend, FakeDataFrame


class _Monitor:
    def __init__(self, result_factory):
        self.result_factory = result_factory
        self.checked_fqns = []

    def check_from_schema(self, fqn, schema_dict, raise_on_critical=False):
        self.checked_fqns.append((fqn, raise_on_critical))
        return MonitorReport(fqn, [self.result_factory(fqn)])


def test_publication_import_loads_neither_databricks_module_in_a_fresh_interpreter():
    code = (
        "import skifer.observability.publication, sys; "
        "assert 'skifer.observability.uc_mirror' not in sys.modules; "
        "assert 'skifer.semantic.metric_views' not in sys.modules"
    )
    subprocess.run([sys.executable, "-I", "-c", code], check=True)


class _SequenceMonitor:
    def __init__(self, result_factories):
        self.result_factories = list(result_factories)

    def check_from_schema(self, fqn, schema_dict, raise_on_critical=False):
        result_factory = self.result_factories.pop(0)
        return MonitorReport(fqn, [result_factory(fqn)])


class _CapturingAlertRouter:
    def __init__(self, error=None):
        self.calls = []
        self.error = error

    def alert_incident(self, ctx, **kwargs):
        if self.error is not None:
            raise self.error
        self.calls.append(("incident", ctx, kwargs))

    def alert_breaking_change(self, ctx, **kwargs):
        if self.error is not None:
            raise self.error
        self.calls.append(("breaking", ctx, kwargs))


def _definition():
    return ContractDefinition("sales.orders", "1.0.0", "hash", "{}", "sales.orders", None)


def _contract_definition(version, definition_hash, fields):
    canonical_json = json.dumps({
        "data_product": {"id": "sales.orders", "version": version},
        "contract": {
            "output": [
                {"name": name, **spec}
                for name, spec in fields.items()
            ],
        },
    })
    return ContractDefinition(
        "sales.orders",
        version,
        definition_hash,
        canonical_json,
        "sales.orders",
        None,
    )


def _metadata_definition():
    canonical_json = json.dumps({
        "data_product": {"id": "sales.orders", "version": "1.0.0"},
        "contract": {
            "output": [
                {
                    "name": "customer_email",
                    "logical_type": "string",
                    "classification": "pii",
                }
            ]
        },
    })
    return ContractDefinition(
        "sales.orders",
        "1.0.0",
        "definition-hash",
        canonical_json,
        "sales.orders",
        "data-platform",
    )


def _pass_result(fqn):
    return CheckResult(
        NullCheck(table=fqn, column="id", severity="critical"),
        status=CheckStatus.PASS,
        actual_value=0,
        expected_value=0,
        message="ok",
        severity="critical",
    )


def _fail_result(fqn):
    return CheckResult(
        NullCheck(table=fqn, column="id", severity="critical"),
        status=CheckStatus.FAIL,
        actual_value=1,
        expected_value=0,
        message="null id",
        severity="critical",
    )


def _complete_validation(store, run, definition, result_factory=_pass_result):
    return validate_staging(
        _Monitor(result_factory), store, run, {}, definition
    )


def _assert_promotion_refused_without_effect(store, backend, run):
    assert run.target_fqn not in backend._written
    assert run.staging_fqn not in backend._dropped
    assert all(
        event.state not in {"PROMOTING", "PROMOTED"}
        for event in store.list_history(run.target_fqn)
    )


def _legacy_schema():
    return {
        "data_product": {"id": "sales.orders", "version": "1.0.0"},
        "contract": {
            "output": {
                "id": {"logical_type": "integer", "required": True},
            },
        },
        "tables": [{"name": "silver.orders", "alias": "orders"}],
    }


def _legacy_definition():
    return canonicalize_contract(parse_to_ir(_legacy_schema()))


def test_staging_run_is_safe_and_persisted():
    definition = _definition()
    store = SqliteCertificationStore(":memory:")
    run = start_publication_run("main.gold.orders", definition, store, "123e4567-e89b-12d3-a456-426614174000")
    assert run.staging_fqn == "main._skifer_staging.orders_123e4567e89b12d3a456426614174000"
    assert store.get_run(run.run_id).state == "STARTED"


def test_staging_run_accepts_backend_quoted_target_fqn():
    definition = _definition()
    store = SqliteCertificationStore(":memory:")
    run = start_publication_run(
        "`main`.`gold`.`orders`",
        definition,
        store,
        "123e4567-e89b-12d3-a456-426614174000",
    )

    assert run.target_fqn == "main.gold.orders"
    assert run.staging_fqn == "main._skifer_staging.orders_123e4567e89b12d3a456426614174000"


def test_staging_write_records_staged_run():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = start_publication_run("gold.orders", definition, store)
    staged = stage_dataframe(backend, run, definition, store, FakeDataFrame([{"id": 1}]))
    assert staged.state.value == "STAGED"
    assert backend.read_staging(staged.staging_fqn)._rows[0]["id"] == 1


def test_quarantine_snapshots_before_removing_staging():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(backend, start_publication_run("gold.orders", definition, store), definition, store, FakeDataFrame([{"id": 1}]))
    result = quarantine_staging(backend, run, definition, store)
    assert result.state == "QUARANTINED"
    assert backend.read_staging(result.quarantine_fqn)._rows[0]["id"] == 1


def test_row_quarantine_only_keeps_failed_row_predicates_and_reserves_columns():
    result = CheckResult(NullCheck(table="t", column="id"), passed=False, message="null")
    assert row_violation_predicates([result]) == {"NullCheck:0": "`id` IS NULL"}
    with pytest.raises(ValueError, match="_violations"):
        validate_reserved_columns(["id", "_violations"])


def test_quarantine_marks_same_rows_as_count(spark):
    class SparkPublicationBackend:
        def __init__(self):
            self.spark_backend = SparkBackend(spark=spark, is_local=True)
            self.frames = {}

        def sql(self, query):
            return self.spark_backend.sql(query)

        def write_staging(self, df, fqn):
            self.frames[fqn] = df

        def read_staging(self, fqn):
            return self.frames[fqn]

        def list_columns(self, fqn):
            return self.frames[fqn].columns

        def tag_row_violations(self, df, predicates, run_id, contract_version):
            return self.spark_backend.tag_row_violations(
                df, predicates, run_id, contract_version
            )

        def drop_staging(self, fqn):
            self.frames.pop(fqn, None)

    backend = SparkPublicationBackend()
    output = spark.createDataFrame(
        [(-1, True), (-1, False), (1, True), (None, True)],
        "amount long, active boolean",
    )
    output.createOrReplaceTempView("plan50_publication_output")
    check = ViolationCountCheck(
        table="plan50_publication_output",
        name="negative_active_amount",
        predicates=[
            {"column": "amount", "operator": "less_than", "value": 0},
            {"column": "active", "operator": "equals", "value": True},
        ],
        max_violations=0,
        severity="critical",
    )
    count_result = check.evaluate(backend, "plan50_publication_output")
    definition = _definition()
    store = SqliteCertificationStore(":memory:")
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        output,
    )

    quarantined = quarantine_staging(
        backend, run, definition, store, results=[count_result]
    )
    rows = backend.read_staging(quarantined.quarantine_fqn).collect()
    marked = [
        (row["amount"], row["active"])
        for row in rows
        if row["_violations"]
    ]

    assert count_result.actual_value == 1
    assert marked == [(-1, True)]
    assert len(marked) == count_result.actual_value


def test_promotion_is_idempotent_after_staged_write():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(backend, start_publication_run("gold.orders", definition, store), definition, store, FakeDataFrame([{"id": 1}]))
    _complete_validation(store, run, definition)
    assert promote_staging(backend, run, definition, store).state.value == "PROMOTED"
    assert promote_staging(backend, run, definition, store).state.value == "PROMOTED"


def test_promotion_resumes_run_recorded_as_promoting_after_crash():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_pass_result), store)
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    backend._written.pop("gold.orders", None)
    _complete_validation(store, run, definition)
    store.append_run_event(
        RunEvent(
            f"{run.run_id}:PROMOTING",
            run.run_id,
            run.target_fqn,
            RunState.PROMOTING.value,
            definition.contract_id,
            definition.contract_version,
            definition.definition_hash,
            datetime.now(timezone.utc),
            target_fqn=run.target_fqn,
            staging_fqn=run.staging_fqn,
        )
    )
    backend.write_table(backend.read_staging(run.staging_fqn), run.target_fqn)

    resumed = coordinator.resume(run, definition)

    assert resumed.state == "PROMOTED"
    assert resumed.report is None
    assert store.get_run(run.run_id).state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]


def test_resume_indexes_metadata_reconstructed_from_contract():
    from skifer.observability.metadata_store import SqliteMetadataStore

    definition = _metadata_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    metadata_store = SqliteMetadataStore(":memory:")
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, metadata_store=metadata_store
    )
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"customer_email": "person@example.com"}]),
    )
    _complete_validation(store, run, definition)

    result = coordinator.resume(run, definition)

    record = metadata_store.get("gold.orders")
    assert result.state == "PROMOTED"
    assert record is not None
    assert record.data_product_id == "sales.orders"
    assert record.contract_version == "1.0.0"
    assert record.definition_hash == "definition-hash"
    assert record.last_run_id == run.run_id
    assert record.columns[0].name == "customer_email"
    assert record.columns[0].logical_type == "string"
    assert record.columns[0].classification == "pii"
    assert record.lineage == {}


def test_resume_metadata_store_failure_is_non_blocking():
    class _FailingMetadataStore:
        def get(self, target_fqn):
            return None

        def upsert(self, record):
            raise RuntimeError("metadata unavailable")

    definition = _metadata_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, metadata_store=_FailingMetadataStore()
    )
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"customer_email": "person@example.com"}]),
    )
    _complete_validation(store, run, definition)

    with pytest.warns(RuntimeWarning, match="failed to index resumed publication"):
        result = coordinator.resume(run, definition)

    assert result.state == "PROMOTED"
    assert backend._written["gold.orders"] == [
        {"customer_email": "person@example.com"}
    ]


def test_resume_metadata_failure_is_non_blocking_when_warnings_are_errors():
    class _FailingMetadataStore:
        def get(self, target_fqn):
            return None

        def upsert(self, record):
            raise RuntimeError("metadata unavailable")

    definition = _metadata_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, metadata_store=_FailingMetadataStore()
    )
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"customer_email": "person@example.com"}]),
    )
    _complete_validation(store, run, definition)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = coordinator.resume(run, definition)

    assert result.state == "PROMOTED"


def test_promotion_fast_path_drops_orphaned_staging_without_rewriting_target(monkeypatch):
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    _complete_validation(store, run, definition)

    assert promote_staging(backend, run, definition, store).state.value == "PROMOTED"

    write_calls = []
    original_write_table = backend.write_table

    def recording_write_table(df, fqn, mode="overwrite"):
        write_calls.append((fqn, mode, list(df._rows)))
        return original_write_table(df, fqn, mode)

    monkeypatch.setattr(backend, "write_table", recording_write_table)
    backend._tables[run.staging_fqn] = [{"id": 99}]
    dropped_before = len(backend._dropped)

    promoted = promote_staging(backend, run, definition, store)

    assert promoted.state.value == "PROMOTED"
    assert write_calls == []
    assert backend._written["gold.orders"] == [{"id": 1}]
    assert backend._dropped[dropped_before:] == [run.staging_fqn]


def test_promotion_rejects_staged_run_without_recorded_checks():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(backend, start_publication_run("gold.orders", definition, store), definition, store, FakeDataFrame([{"id": 1}]))

    with pytest.raises(
        ValueError,
        match=f"Validation incomplete for run '{run.run_id}': validation manifest is missing",
    ):
        promote_staging(backend, run, definition, store)

    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_refuses_crash_after_staged_before_monitor_without_effect():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": None}]),
    )

    with pytest.raises(ValueError, match=f"Validation incomplete for run '{run.run_id}'"):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            run, definition
        )

    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_refuses_crash_midway_through_check_results_without_effect():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    first = StoredCheckResult(
        "check-1", run.run_id, "NullCheck", ContractScope.ROW,
        "critical", CheckStatus.PASS, "0", "0", "ok",
    )
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", run.staging_fqn,
        definition.definition_hash, ["check-1", "check-2"],
        datetime.now(timezone.utc),
    ))
    store.append_check_results([first])

    with pytest.raises(
        ValueError,
        match=f"Validation incomplete for run '{run.run_id}': completion marker is missing",
    ):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            run, definition
        )

    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_promotes_crash_after_validation_before_promoting():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    _complete_validation(store, run, definition)

    result = PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
        run, definition
    )

    assert result.state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]


def test_resume_revalidates_legacy_run_from_matching_schema_and_staging():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )

    result = PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
        run, definition, schema_dict=schema_dict
    )

    assert result.state == "PROMOTED"
    assert result.report is not None
    assert store.get_check_results(run.run_id)
    assert [record.kind for record in store.get_validation_records(run.run_id)] == [
        "manifest", "complete",
    ]


def test_resume_wrong_identity_writes_nothing_then_correct_identity_recovers():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    wrong_schema = _legacy_schema()
    wrong_schema["data_product"]["version"] = "2.0.0"
    wrong_definition = canonicalize_contract(parse_to_ir(wrong_schema))
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    coordinator = PublicationCoordinator(backend, _Monitor(_pass_result), store)

    with pytest.raises(ValueError, match="definition hash does not match"):
        coordinator.resume(run, wrong_definition, schema_dict=wrong_schema)

    validation_records_after_refusal = store.get_validation_records(run.run_id)
    check_results_after_refusal = store.get_check_results(run.run_id)
    _assert_promotion_refused_without_effect(store, backend, run)

    result = coordinator.resume(run, definition, schema_dict=schema_dict)

    assert validation_records_after_refusal == []
    assert check_results_after_refusal == []
    assert result.state == "PROMOTED"
    assert backend._written[run.target_fqn] == [{"id": 1}]


def test_resume_refuses_unrecorded_staging_identity_without_validation_writes():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    supplied_run = PublicationRun(
        run.run_id, run.target_fqn, "_skifer_staging.other", RunState.STAGED
    )

    with pytest.raises(ValueError, match="staging identity does not match the recorded run"):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            supplied_run, definition, schema_dict=schema_dict
        )

    assert store.get_validation_records(run.run_id) == []
    assert store.get_check_results(run.run_id) == []
    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_refuses_conflicting_append_only_manifest_without_writes():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    conflicting = ValidationRecord(
        "conflicting-manifest", run.run_id, "manifest", run.staging_fqn,
        "other-hash", [], datetime.now(timezone.utc),
    )
    store.append_validation_record(conflicting)

    with pytest.raises(ValueError, match="intervention is required"):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            run, definition, schema_dict=schema_dict
        )

    assert store.get_validation_records(run.run_id) == [conflicting]
    assert store.get_check_results(run.run_id) == []
    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_quarantines_legacy_run_when_revalidation_fails_critically():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": None}]),
    )

    result = PublicationCoordinator(backend, _Monitor(_fail_result), store).resume(
        run, definition, schema_dict=schema_dict
    )

    assert result.state == "QUARANTINED"
    assert result.report is not None
    assert "gold.orders" not in backend._written
    assert store.get_check_results(run.run_id)[0].status is CheckStatus.FAIL
    assert [record.kind for record in store.get_validation_records(run.run_id)] == [
        "manifest", "complete",
    ]


def test_resume_refuses_legacy_run_when_supplied_schema_hash_differs():
    definition = _legacy_definition()
    mismatched_schema = _legacy_schema()
    mismatched_schema["data_product"]["version"] = "2.0.0"
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )

    with pytest.raises(ValueError, match="does not match the definition hash"):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            run, definition, schema_dict=mismatched_schema
        )

    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_refuses_legacy_run_when_staging_is_missing():
    schema_dict = _legacy_schema()
    definition = _legacy_definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    backend._tables.pop(run.staging_fqn)

    with pytest.raises(ValueError, match="staging is not readable"):
        PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
            run, definition, schema_dict=schema_dict
        )

    _assert_promotion_refused_without_effect(store, backend, run)


def test_resume_promoted_run_is_idempotent_without_validation_manifest():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    store.append_run_event(RunEvent(
        f"{run.run_id}:PROMOTED", run.run_id, run.target_fqn, "PROMOTED",
        definition.contract_id, definition.contract_version,
        definition.definition_hash, datetime.now(timezone.utc),
        target_fqn=run.target_fqn, staging_fqn=run.staging_fqn,
    ))

    result = PublicationCoordinator(backend, _Monitor(_pass_result), store).resume(
        run, definition
    )

    assert result.state == "PROMOTED"
    assert store.get_validation_records(run.run_id) == []
    assert "gold.orders" not in backend._written


def test_publication_with_zero_checks_persists_empty_manifest_and_promotes():
    class EmptyMonitor:
        def check_from_schema(self, fqn, schema_dict, raise_on_critical=False):
            return MonitorReport(fqn, [])

    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    result = PublicationCoordinator(backend, EmptyMonitor(), store).publish(
        FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition()
    )

    manifest, complete = store.get_validation_records(result.run.run_id)
    assert result.state == "PROMOTED"
    assert manifest.kind == "manifest"
    assert manifest.expected_check_ids == []
    assert complete.kind == "complete"


@pytest.mark.parametrize(
    ("staging_fqn", "definition_hash", "message"),
    [
        ("_skifer_staging.other", "hash", "staging identity does not match"),
        (None, "other-hash", "definition hash does not match"),
    ],
)
def test_promotion_refuses_mismatched_validation_identity_without_effect(
    staging_fqn, definition_hash, message
):
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", staging_fqn or run.staging_fqn,
        definition_hash, [], datetime.now(timezone.utc),
    ))
    store.append_validation_record(ValidationRecord(
        "complete", run.run_id, "complete", run.staging_fqn,
        definition.definition_hash, [], datetime.now(timezone.utc),
    ))

    with pytest.raises(ValueError, match=message):
        promote_staging(backend, run, definition, store)

    _assert_promotion_refused_without_effect(store, backend, run)


def test_promotion_refuses_definition_hash_different_from_recorded_run():
    recorded_definition = _definition()
    supplied_definition = ContractDefinition(
        recorded_definition.contract_id,
        recorded_definition.contract_version,
        "supplied-hash",
        recorded_definition.canonical_json,
        recorded_definition.data_product_id,
        recorded_definition.owner,
    )
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", recorded_definition, store),
        recorded_definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", run.staging_fqn,
        supplied_definition.definition_hash, [], datetime.now(timezone.utc),
    ))
    store.append_validation_record(ValidationRecord(
        "complete", run.run_id, "complete", run.staging_fqn,
        supplied_definition.definition_hash, [], datetime.now(timezone.utc),
    ))

    with pytest.raises(ValueError, match="definition hash does not match"):
        promote_staging(backend, run, supplied_definition, store)

    _assert_promotion_refused_without_effect(store, backend, run)


def test_promotion_refuses_complete_marker_when_expected_result_is_missing():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", run.staging_fqn,
        definition.definition_hash, ["missing-check"], datetime.now(timezone.utc),
    ))
    store.append_validation_record(ValidationRecord(
        "complete", run.run_id, "complete", run.staging_fqn,
        definition.definition_hash, [], datetime.now(timezone.utc),
    ))

    with pytest.raises(ValueError, match="expected check results are missing"):
        promote_staging(backend, run, definition, store)

    _assert_promotion_refused_without_effect(store, backend, run)


def test_promotion_rejects_recorded_critical_check_failures_before_target_write():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(backend, start_publication_run("gold.orders", definition, store), definition, store, FakeDataFrame([{"id": 1}]))
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", run.staging_fqn,
        definition.definition_hash, ["check-1"], datetime.now(timezone.utc),
    ))
    store.append_check_results([
        StoredCheckResult(
            "check-1",
            run.run_id,
            "NullCheck",
            ContractScope.ROW,
            "critical",
            CheckStatus.FAIL,
            "1",
            "0",
            "null",
        )
    ])
    store.append_validation_record(ValidationRecord(
        "complete", run.run_id, "complete", run.staging_fqn,
        definition.definition_hash, [], datetime.now(timezone.utc),
    ))

    with pytest.raises(ValueError, match="recorded critical check failures block promotion"):
        promote_staging(backend, run, definition, store)

    assert "gold.orders" not in backend._written


def test_promotion_allows_warning_check_failures():
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(backend, start_publication_run("gold.orders", definition, store), definition, store, FakeDataFrame([{"id": 1}]))
    store.append_validation_record(ValidationRecord(
        "manifest", run.run_id, "manifest", run.staging_fqn,
        definition.definition_hash, ["check-1"], datetime.now(timezone.utc),
    ))
    store.append_check_results([
        StoredCheckResult(
            "check-1",
            run.run_id,
            "NullCheck",
            ContractScope.ROW,
            "warning",
            CheckStatus.FAIL,
            "1",
            "0",
            "null",
        )
    ])
    store.append_validation_record(ValidationRecord(
        "complete", run.run_id, "complete", run.staging_fqn,
        definition.definition_hash, [], datetime.now(timezone.utc),
    ))

    promoted = promote_staging(backend, run, definition, store)

    assert promoted.state.value == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]


def test_publication_events_and_certification_key_on_physical_target_fqn():
    target_fqn = "gold.fact_orders"
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()

    run = start_publication_run(target_fqn, definition, store)
    assert store.get_run(run.run_id).dataset == target_fqn

    run = stage_dataframe(backend, run, definition, store, FakeDataFrame([{"id": 1}]))
    assert store.get_run(run.run_id).dataset == target_fqn

    _complete_validation(store, run, definition)
    run = promote_staging(backend, run, definition, store)
    assert store.get_run(run.run_id).dataset == target_fqn
    assert store.get_certification(target_fqn, "default").status == "CERTIFIED"


def test_quarantine_event_keys_on_physical_target_fqn():
    target_fqn = "gold.fact_orders"
    definition = _definition()
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    run = stage_dataframe(
        backend,
        start_publication_run(target_fqn, definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )

    quarantine_staging(backend, run, definition, store)

    assert store.get_run(run.run_id).dataset == target_fqn


def test_publication_coordinator_promotes_clean_staging():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    monitor = _Monitor(_pass_result)
    coordinator = PublicationCoordinator(backend, monitor, store)

    result = coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition())

    assert isinstance(result, PublicationResult)
    assert result.state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]
    assert monitor.checked_fqns == [(result.run.staging_fqn, False)]
    assert store.get_check_results(result.run.run_id)[0].status is CheckStatus.PASS
    definition = _definition()
    assert store.get_contract_by_hash(
        definition.contract_id, definition.definition_hash
    ) == definition


def test_publication_coordinator_quarantines_critical_failure_without_target_write():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_fail_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition())

    assert result.state == "QUARANTINED"
    assert "gold.orders" not in backend._written
    assert store.get_run(result.run.run_id).state == "QUARANTINED"
    definition = _definition()
    assert store.get_contract_by_hash(
        definition.contract_id, definition.definition_hash
    ) == definition


def test_quarantine_alerts_with_opened_incidents_and_config_without_data_values():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    config = {"slack_webhook": "https://alerts.example.test/hook"}
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_fail_result),
        store,
        alert_router=router,
        alert_config=config,
    )

    result = coordinator.publish(
        FakeDataFrame([{"id": "secret-data-value"}]),
        "gold.orders",
        {},
        _definition(),
    )

    assert result.state == "QUARANTINED"
    assert len(router.calls) == 1
    kind, ctx, payload = router.calls[0]
    assert kind == "incident"
    assert ctx is None
    assert payload["target_fqn"] == "gold.orders"
    assert payload["incidents"] == store.list_incidents()
    assert payload["config"] == config
    assert "secret-data-value" not in repr(payload["incidents"])


def test_quarantine_without_router_keeps_result_and_does_not_alert():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_fail_result), store)

    result = coordinator.publish(
        FakeDataFrame([{"id": None}]),
        "gold.orders",
        {},
        _definition(),
    )

    assert result.state == "QUARANTINED"


def test_quarantine_router_failure_is_non_blocking_and_redacted():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter(RuntimeError("secret webhook failure"))
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_fail_result),
        store,
        alert_router=router,
    )

    with pytest.warns(RuntimeWarning) as caught:
        result = coordinator.publish(
            FakeDataFrame([{"id": None}]),
            "gold.orders",
            {},
            _definition(),
        )

    assert result.state == "QUARANTINED"
    assert [str(item.message) for item in caught if not issubclass(item.category, ResourceWarning)] == [
        "[Alerts] failed to alert incident: RuntimeError"
    ]


def test_quarantine_alert_failure_is_non_blocking_when_warnings_are_errors():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_fail_result),
        store,
        alert_router=_CapturingAlertRouter(RuntimeError("secret webhook failure")),
    )

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = coordinator.publish(
            FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition()
        )

    assert result.state == "QUARANTINED"


def test_first_promotion_does_not_alert_breaking_change():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    definition = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )

    result = coordinator.publish(
        FakeDataFrame([{"id": 1}]), "gold.orders", {}, definition
    )

    assert result.state == "PROMOTED"
    assert router.calls == []


def test_same_hash_and_added_field_do_not_alert_breaking_change():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    original = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    added = _contract_definition(
        "1.1.0",
        "hash-v2",
        {
            "id": {"logical_type": "integer", "required": True},
            "label": {"logical_type": "string", "required": False},
        },
    )

    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, original)
    coordinator.publish(FakeDataFrame([{"id": 2}]), "gold.orders", {}, original)
    coordinator.publish(
        FakeDataFrame([{"id": 3, "label": "safe"}]),
        "gold.orders",
        {},
        added,
    )

    assert router.calls == []


@pytest.mark.parametrize(
    ("version", "definition_hash", "fields"),
    [
        ("2.0.0", "hash-removed", {}),
        (
            "2.0.0",
            "hash-retyped",
            {"id": {"logical_type": "string", "required": True}},
        ),
    ],
)
def test_breaking_change_alert_exposes_versions(version, definition_hash, fields):
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
        alert_config={"email": {"to": ["owner@example.test"]}},
    )
    original = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    changed = _contract_definition(version, definition_hash, fields)

    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, original)
    result = coordinator.publish(
        FakeDataFrame([{"id": 2}]), "gold.orders", {}, changed
    )

    assert result.state == "PROMOTED"
    assert len(router.calls) == 1
    kind, ctx, payload = router.calls[0]
    assert kind == "breaking"
    assert ctx is None
    assert payload["target_fqn"] == "gold.orders"
    assert payload["diff"].breaking is True
    assert payload["diff"].from_version == "1.0.0"
    assert payload["diff"].to_version == version
    assert not hasattr(payload["diff"], "removed")


def test_breaking_change_without_version_bump_is_alerted():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    original = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    changed = _contract_definition("1.0.0", "hash-v2", {})

    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, original)
    coordinator.publish(FakeDataFrame([{}]), "gold.orders", {}, changed)

    assert len(router.calls) == 1
    assert router.calls[0][2]["diff"].from_version == "1.0.0"
    assert router.calls[0][2]["diff"].to_version == "1.0.0"


def test_unregistered_previous_definition_skips_alert_without_warning():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    store.append_run_event(
        RunEvent(
            "legacy-run:PROMOTED",
            "legacy-run",
            "gold.orders",
            "PROMOTED",
            "sales.orders",
            "0.9.0",
            "legacy-unregistered-hash",
            datetime(2026, 9, 1, tzinfo=timezone.utc),
            target_fqn="gold.orders",
            staging_fqn="_skifer_staging.orders_legacy",
        )
    )
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    definition = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", {}, definition
        )

    assert result.state == "PROMOTED"
    assert router.calls == []
    assert caught == []


def test_breaking_change_router_failure_is_non_blocking_and_redacted():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter(RuntimeError("secret webhook failure"))
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    original = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    changed = _contract_definition("2.0.0", "hash-v2", {})
    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, original)

    with pytest.warns(RuntimeWarning) as caught:
        result = coordinator.publish(
            FakeDataFrame([{}]), "gold.orders", {}, changed
        )

    assert result.state == "PROMOTED"
    assert [str(item.message) for item in caught if not issubclass(item.category, ResourceWarning)] == [
        "[Alerts] failed to alert breaking change: RuntimeError"
    ]


def test_breaking_change_alert_failure_is_non_blocking_when_warnings_are_errors():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=_CapturingAlertRouter(RuntimeError("secret webhook failure")),
    )
    original = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    changed = _contract_definition("2.0.0", "hash-v2", {})
    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, original)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = coordinator.publish(FakeDataFrame([{}]), "gold.orders", {}, changed)

    assert result.state == "PROMOTED"


def test_previous_promotion_read_failure_is_non_blocking_and_redacted(monkeypatch):
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    monkeypatch.setattr(
        store,
        "get_latest_promoted",
        lambda target_fqn: (_ for _ in ()).throw(RuntimeError("secret store error")),
    )

    with pytest.warns(RuntimeWarning) as caught:
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]),
            "gold.orders",
            {},
            _contract_definition(
                "1.0.0",
                "hash-v1",
                {"id": {"logical_type": "integer", "required": True}},
            ),
        )

    assert result.state == "PROMOTED"
    assert [str(item.message) for item in caught if not issubclass(item.category, ResourceWarning)] == [
        "[Alerts] failed to read previous publication: RuntimeError"
    ]


def test_previous_read_failure_is_non_blocking_when_warnings_are_errors(monkeypatch):
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=_CapturingAlertRouter(),
    )
    monkeypatch.setattr(
        store,
        "get_latest_promoted",
        lambda target_fqn: (_ for _ in ()).throw(RuntimeError("secret store error")),
    )

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition()
        )

    assert result.state == "PROMOTED"


def test_resume_with_router_emits_no_alerts():
    definition = _contract_definition(
        "1.0.0",
        "hash-v1",
        {"id": {"logical_type": "integer", "required": True}},
    )
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"id": 1}]),
    )
    _complete_validation(store, run, definition)

    result = coordinator.resume(run, definition)

    assert result.state == "PROMOTED"
    assert router.calls == []


def test_publication_registers_same_definition_idempotently():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_pass_result), store)
    definition = _definition()

    first = coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, definition)
    second = coordinator.publish(FakeDataFrame([{"id": 2}]), "gold.orders", {}, definition)

    assert first.state == "PROMOTED"
    assert second.state == "PROMOTED"
    assert store.get_contract_by_hash(
        definition.contract_id, definition.definition_hash
    ) == definition


def test_publication_coordinator_propagates_check_error_instead_of_quarantined():
    class _BrokenWriteBackend(FakeBackend):
        def write_staging(self, df, fqn):
            if "_skifer_quarantine" in fqn:
                raise RuntimeError("permission denied on quarantine schema")
            super().write_staging(df, fqn)

    store, backend = SqliteCertificationStore(":memory:"), _BrokenWriteBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_fail_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition())

    assert result.state == "CHECK_ERROR"
    assert store.get_run(result.run.run_id).state == "CHECK_ERROR"


def test_publication_coordinator_keeps_previous_target_after_failed_middle_run():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    monitor = _SequenceMonitor([_pass_result, _fail_result, _pass_result])
    coordinator = PublicationCoordinator(backend, monitor, store)

    v1 = coordinator.publish(FakeDataFrame([{"id": 1, "version": "v1"}]), "gold.orders", {}, _definition())
    v2 = coordinator.publish(FakeDataFrame([{"id": None, "version": "v2"}]), "gold.orders", {}, _definition())
    assert backend._written["gold.orders"] == [{"id": 1, "version": "v1"}]
    v3 = coordinator.publish(FakeDataFrame([{"id": 3, "version": "v3"}]), "gold.orders", {}, _definition())

    assert v1.state == "PROMOTED"
    assert v2.state == "QUARANTINED"
    assert v3.state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 3, "version": "v3"}]
    assert store.get_run(v2.run.run_id).state == "QUARANTINED"


def _freeze_run_event_clock(monkeypatch):
    frozen = datetime(2026, 9, 13, 12, 0, tzinfo=timezone.utc)

    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return frozen

    monkeypatch.setattr(certification_store, "datetime", FrozenDateTime)


def _assert_strict_run_event_times(store, dataset):
    occurred_at = [event.occurred_at for event in reversed(store.list_history(dataset))]
    assert all(left < right for left, right in zip(occurred_at, occurred_at[1:]))


def test_frozen_clock_clean_publication_ends_promoted_with_strict_event_times(monkeypatch):
    _freeze_run_event_clock(monkeypatch)
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_pass_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition())

    assert result.state == "PROMOTED"
    assert store.get_run(result.run.run_id).state == "PROMOTED"
    _assert_strict_run_event_times(store, "gold.orders")


def test_frozen_clock_critical_failure_ends_quarantined(monkeypatch):
    _freeze_run_event_clock(monkeypatch)
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_fail_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition())

    assert result.state == "QUARANTINED"
    assert store.get_run(result.run.run_id).state == "QUARANTINED"
    _assert_strict_run_event_times(store, "gold.orders")


def test_frozen_clock_quarantine_write_error_ends_check_error(monkeypatch):
    class BrokenWriteBackend(FakeBackend):
        def write_staging(self, df, fqn):
            if "_skifer_quarantine" in fqn:
                raise RuntimeError("permission denied on quarantine schema")
            super().write_staging(df, fqn)

    _freeze_run_event_clock(monkeypatch)
    store, backend = SqliteCertificationStore(":memory:"), BrokenWriteBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_fail_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition())

    assert result.state == "CHECK_ERROR"
    assert store.get_run(result.run.run_id).state == "CHECK_ERROR"
    _assert_strict_run_event_times(store, "gold.orders")


def test_malformed_previous_promotion_is_non_blocking_after_promotion(monkeypatch):
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_pass_result),
        store,
        alert_router=router,
    )
    monkeypatch.setattr(store, "get_latest_promoted", lambda target_fqn: object())

    with pytest.warns(RuntimeWarning) as caught:
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition()
        )

    assert result.state == "PROMOTED"
    assert [str(item.message) for item in caught if not issubclass(item.category, ResourceWarning)] == [
        "[Alerts] failed to alert breaking change: AttributeError"
    ]


def test_partial_incident_failure_alerts_incidents_opened_before_failure():
    class PartialIncidentStore(SqliteCertificationStore):
        def __init__(self):
            super().__init__(":memory:")
            self.open_calls = 0

        def open_incident(self, incident):
            self.open_calls += 1
            if self.open_calls == 3:
                raise RuntimeError("secret incident store failure")
            return super().open_incident(incident)

    class ThreeFailureMonitor:
        def check_from_schema(self, fqn, schema_dict, raise_on_critical=False):
            return MonitorReport(
                fqn,
                [
                    CheckResult(
                        NullCheck(table=fqn, column=column, severity="critical"),
                        status=CheckStatus.FAIL,
                        message=f"null {column}",
                        severity="critical",
                    )
                    for column in ("id", "amount", "status")
                ],
            )

    store, backend = PartialIncidentStore(), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        ThreeFailureMonitor(),
        store,
        alert_router=router,
    )

    with pytest.warns(RuntimeWarning) as caught:
        result = coordinator.publish(
            FakeDataFrame([{"id": None, "amount": None, "status": None}]),
            "gold.orders",
            {},
            _definition(),
        )

    assert result.state == "QUARANTINED"
    assert [str(item.message) for item in caught if not issubclass(item.category, ResourceWarning)] == [
        "[Incidents] failed to open incident(s): RuntimeError"
    ]
    assert len(router.calls) == 1
    alerted_incidents = router.calls[0][2]["incidents"]
    assert len(alerted_incidents) == 2
    assert {incident.id for incident in alerted_incidents} == {
        incident.id for incident in store.list_open_incidents("gold.orders")
    }


def test_none_incident_results_do_not_trigger_alert_or_warning():
    class NoneIncidentStore(SqliteCertificationStore):
        def open_incident(self, incident):
            return None

    store, backend = NoneIncidentStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_fail_result),
        store,
        alert_router=router,
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = coordinator.publish(
            FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition()
        )

    assert result.state == "QUARANTINED"
    assert router.calls == []
    assert caught == []


@pytest.mark.parametrize("alert_kwargs", [{}, {"alert_config": "not-a-mapping"}])
def test_missing_or_invalid_alert_config_defaults_to_empty_mapping(alert_kwargs):
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    router = _CapturingAlertRouter()
    coordinator = PublicationCoordinator(
        backend,
        _Monitor(_fail_result),
        store,
        alert_router=router,
        **alert_kwargs,
    )

    result = coordinator.publish(
        FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition()
    )

    assert result.state == "QUARANTINED"
    assert router.calls[0][2]["config"] == {}


# ---------------------------------------------------------------------------
# OpenLineage emission at publication (Plan 36.3)
# ---------------------------------------------------------------------------

from skifer.observability.openlineage import InMemoryEmitter, LineageContext, NoOpEmitter  # noqa: E402

_LINEAGE_CONTEXT = LineageContext(job_namespace="skifer", dataset_namespace="skifer://local")
_LINEAGE_RUN_ID = "3f1b2c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"
_LINEAGE_SKIPPED = "[OpenLineage] event skipped: RuntimeError"


def _lineage_schema():
    return {
        "data_product": {"id": "sales.orders", "version": "1.0.0"},
        "contract": {"output": {"id": {"logical_type": "integer", "required": True}}},
        "tables": [{"name": "silver.orders", "alias": "ord"}],
    }


class _RaisingEmitter:
    def emit(self, event):
        raise RuntimeError("https://token:secret@catalog.example.test")


def _lineage_coordinator(backend, monitor, store, emitter, context=_LINEAGE_CONTEXT):
    return PublicationCoordinator(
        backend, monitor, store, lineage_emitter=emitter, lineage_context=context
    )


def _event_types(emitter):
    return [event["eventType"] for event in emitter.events]


def test_lineage_clean_publication_emits_start_then_complete_on_same_run():
    store, backend, emitter = SqliteCertificationStore(":memory:"), FakeBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, emitter)

    result = coordinator.publish(
        FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
    )

    assert result.state == "PROMOTED"
    assert _event_types(emitter) == ["START", "COMPLETE"]
    assert {event["run"]["runId"] for event in emitter.events} == {result.run.run_id}
    start, complete = emitter.events
    assert "dataQualityAssertions" not in start["outputs"][0]["facets"]
    assert "certification" not in start["outputs"][0]["facets"]["skifer"]
    output = complete["outputs"][0]
    assert output["name"] == "gold.orders"
    assert output["facets"]["dataQualityAssertions"]["assertions"] == [
        {"assertion": "NullCheck", "success": True, "severity": "error", "column": "id"}
    ]
    assert output["facets"]["skifer"]["certification"] == "CERTIFIED"


def test_lineage_critical_failure_emits_start_then_fail_uncertified():
    store, backend, emitter = SqliteCertificationStore(":memory:"), FakeBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_fail_result), store, emitter)

    result = coordinator.publish(
        FakeDataFrame([{"id": None}]), "gold.orders", _lineage_schema(), _definition()
    )

    assert result.state == "QUARANTINED"
    assert _event_types(emitter) == ["START", "FAIL"]
    assert {event["run"]["runId"] for event in emitter.events} == {result.run.run_id}
    facets = emitter.events[1]["outputs"][0]["facets"]
    assert facets["skifer"]["certification"] == "UNCERTIFIED"
    assert [a["success"] for a in facets["dataQualityAssertions"]["assertions"]] == [False]
    assert "null id" not in json.dumps(emitter.events)


def test_lineage_check_error_emits_start_then_fail_uncertified():
    class _BrokenWriteBackend(FakeBackend):
        def write_staging(self, df, fqn):
            if "_skifer_quarantine" in fqn:
                raise RuntimeError("permission denied on quarantine schema")
            super().write_staging(df, fqn)

    store, backend, emitter = SqliteCertificationStore(":memory:"), _BrokenWriteBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_fail_result), store, emitter)

    result = coordinator.publish(
        FakeDataFrame([{"id": None}]), "gold.orders", _lineage_schema(), _definition()
    )

    assert result.state == "CHECK_ERROR"
    assert _event_types(emitter) == ["START", "FAIL"]
    assert emitter.events[1]["outputs"][0]["facets"]["skifer"]["certification"] == "UNCERTIFIED"


@pytest.mark.parametrize("traced", [False, True])
def test_lineage_resume_emits_complete_only_from_contract_record(traced):
    from skifer.observability.tracing import InMemoryTracer

    definition = _metadata_definition()
    store, backend, emitter = SqliteCertificationStore(":memory:"), FakeBackend(), InMemoryEmitter()
    monitor = _Monitor(_pass_result)
    if traced:
        monitor.tracer = InMemoryTracer()
    coordinator = _lineage_coordinator(backend, monitor, store, emitter)
    run = stage_dataframe(
        backend,
        start_publication_run("gold.orders", definition, store),
        definition,
        store,
        FakeDataFrame([{"customer_email": "person@example.com"}]),
    )
    _complete_validation(store, run, definition)

    result = coordinator.resume(run, definition)

    assert result.state == "PROMOTED"
    assert _event_types(emitter) == ["COMPLETE"]
    event = emitter.events[0]
    assert event["run"]["runId"] == run.run_id
    facets = event["outputs"][0]["facets"]
    assert "dataQualityAssertions" not in facets
    assert facets["skifer"]["certification"] == "CERTIFIED"
    assert facets["skifer"]["classifications"] == {"customer_email": "pii"}
    assert facets["schema"]["fields"] == [{"name": "customer_email", "type": "string"}]
    assert "person@example.com" not in json.dumps(emitter.events)


def test_lineage_publication_raising_during_staging_emits_fail_and_reraises_same_exception():
    boom = RuntimeError("staging write failed")

    class _BrokenStagingBackend(FakeBackend):
        def write_staging(self, df, fqn):
            raise boom

    store, backend, emitter = SqliteCertificationStore(":memory:"), _BrokenStagingBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, emitter)

    with pytest.raises(RuntimeError) as caught:
        coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
        )

    assert caught.value is boom
    traceback = caught.value.__traceback__
    while traceback.tb_next is not None:
        traceback = traceback.tb_next
    assert traceback.tb_frame.f_code.co_name == "write_staging"
    assert _event_types(emitter) == ["START", "FAIL"]
    assert len({event["run"]["runId"] for event in emitter.events}) == 1
    facets = emitter.events[1]["outputs"][0]["facets"]
    assert "dataQualityAssertions" not in facets
    assert "certification" not in facets["skifer"]


@pytest.mark.parametrize(
    "result_factory, expected_state",
    [(_pass_result, "PROMOTED"), (_fail_result, "QUARANTINED")],
)
def test_lineage_raising_emitter_leaves_publication_identical(result_factory, expected_state):
    def publish(emitter):
        store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
        coordinator = _lineage_coordinator(backend, _Monitor(result_factory), store, emitter)
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]),
            "gold.orders",
            _lineage_schema(),
            _definition(),
            run_id=_LINEAGE_RUN_ID,
        )
        return result, store, backend

    baseline, baseline_store, baseline_backend = publish(None)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        observed, observed_store, observed_backend = publish(_RaisingEmitter())

    assert observed.state == baseline.state == expected_state
    assert observed.run == baseline.run
    assert [(e.event_id, e.state) for e in observed_store.list_history("gold.orders")] == [
        (e.event_id, e.state) for e in baseline_store.list_history("gold.orders")
    ]
    assert observed_store.get_check_results(_LINEAGE_RUN_ID) == baseline_store.get_check_results(
        _LINEAGE_RUN_ID
    )
    assert observed_backend._written == baseline_backend._written
    lineage_warnings = [w for w in caught if str(w.message).startswith("[OpenLineage]")]
    assert [str(w.message) for w in lineage_warnings] == [_LINEAGE_SKIPPED, _LINEAGE_SKIPPED]
    assert all(w.category is RuntimeWarning for w in lineage_warnings)
    assert not any("secret" in str(w.message) for w in caught)


def test_lineage_raising_emitter_under_warnings_as_errors_never_breaks_publication():
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, _RaisingEmitter())
    boom = RuntimeError("staging write failed")

    class _BrokenStagingBackend(FakeBackend):
        def write_staging(self, df, fqn):
            raise boom

    failing = _lineage_coordinator(
        _BrokenStagingBackend(), _Monitor(_pass_result),
        SqliteCertificationStore(":memory:"), _RaisingEmitter(),
    )

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        result = coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
        )
        with pytest.raises(RuntimeError) as caught:
            failing.publish(
                FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
            )

    assert result.state == "PROMOTED"
    assert store.get_run(result.run.run_id).state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]
    assert caught.value is boom


@pytest.mark.parametrize(
    "emitter, context",
    [
        (None, _LINEAGE_CONTEXT),
        (NoOpEmitter(), _LINEAGE_CONTEXT),
        (InMemoryEmitter(), None),
    ],
    ids=["no-emitter", "noop-emitter", "no-context"],
)
def test_lineage_disabled_never_builds_a_record(monkeypatch, emitter, context):
    import skifer.observability.metadata_index as metadata_index

    calls = []
    monkeypatch.setattr(metadata_index, "index_schema", lambda *a, **k: calls.append("index"))
    monkeypatch.setattr(
        metadata_index, "dataset_record_from_definition", lambda *a, **k: calls.append("definition")
    )
    store, backend = SqliteCertificationStore(":memory:"), FakeBackend()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, emitter, context)

    result = coordinator.publish(
        FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
    )
    resumed = coordinator.resume(result.run, _definition())

    assert result.state == resumed.state == "PROMOTED"
    assert calls == []
    assert getattr(emitter, "events", []) == []


def test_lineage_enabled_builds_record_through_patched_index_schema(monkeypatch):
    import skifer.observability.metadata_index as metadata_index

    original = metadata_index.index_schema
    calls = []

    def counting_index_schema(*args, **kwargs):
        calls.append(kwargs.get("target_fqn"))
        return original(*args, **kwargs)

    monkeypatch.setattr(metadata_index, "index_schema", counting_index_schema)
    store, backend, emitter = SqliteCertificationStore(":memory:"), FakeBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, emitter)

    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition())

    assert calls == ["gold.orders", "gold.orders"]
    assert _event_types(emitter) == ["START", "COMPLETE"]


def test_lineage_publish_tolerates_a_promoted_result_without_report(monkeypatch):
    """`_publish_run` returning `report=None` must not raise when reading check
    results for the COMPLETE event — a defensive `getattr` guards a future
    path, not the current `_publish_run` (Plan 36 review)."""
    store, backend, emitter = SqliteCertificationStore(":memory:"), FakeBackend(), InMemoryEmitter()
    coordinator = _lineage_coordinator(backend, _Monitor(_pass_result), store, emitter)
    run = PublicationRun(_LINEAGE_RUN_ID, "gold.orders", "_skifer_staging.gold_orders", RunState.PROMOTED)
    stub_result = PublicationResult(run, None, "PROMOTED")
    monkeypatch.setattr(coordinator, "_publish_run", lambda *a, **k: stub_result)

    result = coordinator.publish(
        FakeDataFrame([{"id": 1}]), "gold.orders", _lineage_schema(), _definition()
    )

    assert result is stub_result
    assert _event_types(emitter) == ["START", "COMPLETE"]
    assert "dataQualityAssertions" not in emitter.events[1]["outputs"][0]["facets"]


# ---------------------------------------------------------------------------
# Unity Catalog certification tags — Plan 41.7
# ---------------------------------------------------------------------------

class _TaggingBackend(FakeBackend):
    def __init__(self, error=None):
        super().__init__()
        self.tag_sql = []
        self.error = error

    def execute_sql(self, sql):
        if "SET TAGS" in sql:
            if self.error is not None:
                raise self.error
            self.tag_sql.append(sql)
        return None


def test_uc_tags_are_off_by_default():
    store, backend = SqliteCertificationStore(":memory:"), _TaggingBackend()
    coordinator = PublicationCoordinator(backend, _Monitor(_pass_result), store)

    result = coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition())

    assert result.state == "PROMOTED"
    assert backend.tag_sql == []


def test_uc_tags_mark_a_promoted_table_certified():
    store, backend = SqliteCertificationStore(":memory:"), _TaggingBackend()
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, uc_certification_tags=True
    )

    coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition())

    assert len(backend.tag_sql) == 1
    sql = backend.tag_sql[0]
    assert sql.startswith("ALTER TABLE `gold`.`orders` SET TAGS")
    assert "'certification' = 'CERTIFIED'" in sql
    assert "'contract_version' = '1.0.0'" in sql


def test_uc_tags_leave_a_quarantined_publication_alone():
    store, backend = SqliteCertificationStore(":memory:"), _TaggingBackend()
    coordinator = PublicationCoordinator(
        backend, _Monitor(_fail_result), store, uc_certification_tags=True
    )

    result = coordinator.publish(FakeDataFrame([{"id": None}]), "gold.orders", {}, _definition())

    assert result.state == "QUARANTINED"
    assert backend.tag_sql == []


def test_uc_tag_permission_error_never_fails_the_publication():
    store = SqliteCertificationStore(":memory:")
    backend = _TaggingBackend(error=PermissionError("no APPLY TAG"))
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, uc_certification_tags=True
    )

    with pytest.warns(Warning, match="UC tags"):
        result = coordinator.publish(FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition())

    assert result.state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 1}]


def test_missing_uc_mirror_warns_once_and_never_fails_certified_publication(monkeypatch):
    import sys
    import skifer.observability.publication as publication

    store, backend = SqliteCertificationStore(":memory:"), _TaggingBackend()
    coordinator = PublicationCoordinator(
        backend, _Monitor(_pass_result), store, uc_certification_tags=True
    )
    monkeypatch.setitem(sys.modules, "skifer.observability.uc_mirror", None)
    monkeypatch.setattr(publication, "_uc_mirror_missing_warned", False)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        first = coordinator.publish(
            FakeDataFrame([{"id": 1}]), "gold.orders", {}, _definition()
        )
        second = coordinator.publish(
            FakeDataFrame([{"id": 2}]), "gold.orders", {}, _definition()
        )

    uc_warnings = [warning for warning in caught if "UC tags" in str(warning.message)]
    assert first.state == second.state == "PROMOTED"
    assert backend._written["gold.orders"] == [{"id": 2}]
    assert len(uc_warnings) == 1
    assert "skifer-databricks" in str(uc_warnings[0].message)


class TestSparkCertifiedPublication(CertifiedPublicationConformance):
    expected_atomic = False

    @pytest.fixture(autouse=True)
    def disposable_target(self, spark, tmp_path):
        self.spark = spark
        self.backend = SparkBackend(spark)
        self.target_fqn = "default.certified_" + uuid4().hex
        self.reader_stores = {}
        self.db_path = str(tmp_path / "certification.db")
        self.store = SqliteCertificationStore(self.db_path)
        self.definition = _definition()
        self.publisher = SparkCertifiedPublisher(self.backend, self.store)
        with patch.object(self.backend, "write_table", wraps=self.backend.write_table) as self.writes:
            yield
        for event in self.store.list_history(self.target_fqn):
            if event.quarantine_fqn:
                spark.sql(f"DROP TABLE IF EXISTS {event.quarantine_fqn}")
            if event.state == "STARTED":
                spark.sql(f"DROP TABLE IF EXISTS {event.staging_fqn}")
        spark.sql(f"DROP TABLE IF EXISTS {self.target_fqn}")
        self.store.close()

    def source(self, ids):
        return self.spark.createDataFrame([(value,) for value in ids], "id INT")

    def validate(self, run, *, complete=True):
        def evaluate(fqn):
            return NullCheck(table=fqn, column="id", severity="critical").evaluate(self.backend, fqn)

        append = self.store.append_validation_record

        def record(entry):
            if complete or entry.kind != "complete":
                append(entry)

        with patch.object(self.store, "append_validation_record", record):
            return validate_staging(_Monitor(evaluate), self.store, run, {}, self.definition).results

    def rows(self, fqn):
        if self.spark.catalog.tableExists(fqn):
            return [row.asDict() for row in self.spark.table(fqn).collect()]
        return None

    def _visible(self, session, store):
        ids = ()
        if session.catalog.tableExists(self.target_fqn):
            ids = tuple(row.id for row in session.table(self.target_fqn).collect())
        event = store.get_latest_promoted(self.target_fqn)
        certified = store.get_certification(self.target_fqn).status == "CERTIFIED"
        return ids, event.run_id if event and certified else None

    def visible(self):
        return self._visible(self.spark, self.store)

    def replacements(self):
        return sum(call.args[1] == self.target_fqn for call in self.writes.call_args_list)

    def stored_state(self, run):
        return self.store.get_run(run.run_id).state

    @contextmanager
    def foreign_validation(self, run, foreign_run, kind):
        method = "get_validation_records" if kind == "records" else "get_check_results"
        records = getattr(self.store, method)(run.run_id)
        with patch.object(self.store, method, return_value=[
            replace(record, run_id=foreign_run.run_id) for record in records
        ]):
            yield

    @property
    def writer_connection(self):
        return self.spark

    def read_on(self, connection):
        store = self.store if connection is self.spark else self.reader_stores[connection]
        return self._visible(connection, store)

    @contextmanager
    def second_connection(self):
        session = self.spark.newSession()
        store = SqliteCertificationStore(self.db_path)
        try:
            self.reader_stores[session] = store
            yield session
        finally:
            del self.reader_stores[session]
            store.close()

    @contextmanager
    def after_replacement(self, callback):
        append = self.store.append_run_event

        def intercept(event):
            if event.state == "PROMOTED":
                callback()
            append(event)

        with patch.object(self.store, "append_run_event", intercept):
            yield

    def test_validated_stage_cannot_be_overwritten(self):
        run = self._stage(1)
        self.validate(run)
        with pytest.raises(ValueError, match="Publication run already exists"):
            self.publisher.stage(self.source([2]), self.target_fqn, self.definition, run.run_id)
        assert self.rows(run.staging_fqn) == [{"id": 1}]
        assert self.stored_state(run) == "STAGED"
        assert self.visible() == ((), None)

    def test_strong_case_detects_exposed_spark_replacement(self):
        self.expected_atomic = True
        with patch.object(self.publisher, "atomic", True):
            with pytest.raises(AssertionError, match="Inconsistent publication visible to second connection"):
                self.test_atomic_publication()

    def test_kit_detects_early_atomic_fault(self):
        @contextmanager
        def before_write(callback):
            with patch.object(self.backend, "write_table", side_effect=lambda *args: callback()):
                yield

        self.expected_atomic = True
        with patch.object(self.publisher, "atomic", True), patch.object(self, "after_replacement", before_write):
            with pytest.raises(AssertionError, match="Fault occurred before physical replacement"):
                self.test_atomic_publication()

    def test_kit_detects_writer_as_reader(self):
        self.expected_atomic = True
        with patch.object(self.publisher, "atomic", True), patch.object(
            self, "second_connection", return_value=nullcontext(self.spark)
        ):
            with pytest.raises(AssertionError, match="Second connection is the writer session"):
                self.test_atomic_publication()

    def test_kit_detects_two_successful_writers(self):
        lock = Lock()

        class IgnoresStalePredecessor(SparkCertifiedPublisher):
            concurrent_writers = True

            def commit_validated(self, run, validation, expected_previous):
                with lock:
                    latest = self.store.get_latest_promoted(run.target_fqn)
                    return super().commit_validated(run, validation, latest.run_id if latest else None)

        @contextmanager
        def writer():
            with self.second_connection() as session:
                yield session, IgnoresStalePredecessor(SparkBackend(session), self.reader_stores[session])

        with patch.object(self.publisher, "concurrent_writers", True), patch.object(self, "writer", writer):
            with pytest.raises(AssertionError, match="Concurrent writers did not produce exactly one winner"):
                self.test_concurrent_publication()

    def test_kit_detects_missing_certification(self):
        class LosesCertification(SparkCertifiedPublisher):
            def commit_validated(self, run, validation, expected_previous):
                append = self.store.append_run_event

                def lose_promotion(event):
                    if event.state != "PROMOTED":
                        append(event)

                with patch.object(self.store, "append_run_event", lose_promotion):
                    return super().commit_validated(run, validation, expected_previous)

        self.publisher = LosesCertification(self.backend, self.store)
        with pytest.raises(AssertionError, match="Promotion missing definitive certification"):
            self.test_completed_replay()

    def test_kit_detects_duplicate_replacement(self):
        class DoublesPromotion(SparkCertifiedPublisher):
            def stage(self, source, target_fqn, definition, run_id):
                self.source = source
                return super().stage(source, target_fqn, definition, run_id)

            def commit_validated(self, run, validation, expected_previous):
                if self.store.get_run(run.run_id).state == "PROMOTED":
                    self.backend.write_table(self.source, run.target_fqn)
                return super().commit_validated(run, validation, expected_previous)

        self.publisher = DoublesPromotion(self.backend, self.store)
        with pytest.raises(AssertionError, match="Replay doubled promotion"):
            self.test_completed_replay()


def test_publish_certified_spark_matches_historical_publication(spark, tmp_path, monkeypatch):
    from skifer import SkiferEngine
    from skifer.observability.certified_publisher import publish_certified
    from skifer.observability.checks import DataQualityError
    from skifer.observability.monitor import DataMonitor

    monkeypatch.chdir(tmp_path)
    config = tmp_path / "config.yaml"
    config.write_text("default_env: LOCAL\npriority_check: [LOCAL]\nenvironments:\n  LOCAL: {catalog: null}\n")
    store = SqliteCertificationStore(":memory:")
    engine = SkiferEngine(spark=spark, config_path=str(config), force_env="LOCAL", certification_store=store)
    engine.monitor = DataMonitor(engine.backend)
    engine.schema_suffix = "_p" + uuid4().hex
    schema = engine.get_target_schema("silver")
    spark.sql(f"CREATE DATABASE {schema} LOCATION '{tmp_path.as_uri()}/warehouse'")
    targets = [f"{schema}.{name}" for name in ("legacy", "governed")]
    snapshots = []
    try:
        spark.sql(f"CREATE TABLE {schema}.orders USING parquet AS SELECT 7 AS id")
        raw = _legacy_schema()
        raw.update(tables=[{"name": "silver.orders", "alias": "orders"}], keep_all_columns=True)
        for min_rows, expected in [(1, "PROMOTED"), (2, "QUARANTINED")]:
            if expected == "QUARANTINED":
                spark.sql(f"INSERT OVERWRITE TABLE {schema}.orders SELECT 9 AS id")
            raw["observability"] = {"volume": {"min_rows": min_rows, "severity": "critical"}}
            legacy_id, governed_id = str(uuid4()), str(uuid4())
            with pytest.raises(DataQualityError) if expected == "QUARANTINED" else nullcontext():
                engine.run_process_to_table(raw, "silver", "legacy", run_id=legacy_id)
            result = publish_certified(
                parse_to_ir(raw), target_fqn=targets[1], run_id=governed_id,
                publisher=SparkCertifiedPublisher.from_engine(engine), monitor=engine.monitor, store=store,
            )
            assert result.state == store.get_run(legacy_id).state == expected
            assert result.run.state.value == expected
            assert result.run.run_id == governed_id
            assert [r.status.value for r in result.report.results] == [
                "PASS" if expected == "PROMOTED" else "FAIL"
            ]
            events = [store.get_run(run_id) for run_id in (legacy_id, governed_id)]
            for event in events:
                assert not spark.catalog.tableExists(event.staging_fqn)
                if event.quarantine_fqn:
                    snapshots.append(event.quarantine_fqn)
                    assert spark.table(event.quarantine_fqn).collect() == [(9,)]
            if expected == "QUARANTINED":
                assert all(event.quarantine_fqn for event in events)
            legacy, governed = map(store.get_certification, targets)
            assert governed.status == "CERTIFIED"
            assert replace(legacy, dataset=governed.dataset, certified_at=governed.certified_at) == governed
            assert all(spark.table(target).collect() == [(7,)] for target in targets)
            manifest, complete = sorted(store.get_validation_records(governed_id),
                                        key=lambda record: record.kind, reverse=True)
            assert (manifest.kind, complete.kind) == ("manifest", "complete")
            assert manifest.expected_check_ids == [f"{governed_id}:VolumeCheck:0"]
    finally:
        for snapshot in snapshots:
            spark.sql(f"DROP TABLE IF EXISTS {snapshot}")
        spark.sql(f"DROP DATABASE {schema} CASCADE")
        store.close()


@pytest.mark.parametrize(("extra", "environment", "name"), [
    ({"observability": {"custom_checks": [{"name": "negative_id", "violations": [
        {"column": "id", "operator": "less_than", "value": 0}
    ]}]}}, {}, "negative_id"),
    ({"observability": {"volume": {"variation_threshold": 0.1}}}, {}, "VolumeVariationCheck"),
    ({"tables": [{"name": "silver.orders", "alias": "o",
                  "quality_checks": {"drop_duplicates_on": ["id"]}}]}, {}, "UniqueCheck"),
    ({"materialization": {"type": "materialized_view"}}, {}, "materialized_view"),
    ({"materialization": {"type": "streaming_table"}}, {}, "streaming_table"),
    ({"sink": {"type": "jdbc"}}, {}, "sink: jdbc"),
    ({"sink": {"type": "delta"}}, {}, "sink: delta"),
    ({}, {"classification_propagation": "strict"}, "classification_propagation: strict"),
    ({}, {"uc_certification_tags": True}, "uc_certification_tags"),
    ({}, {"alerts": {"email": True}}, "alerts"),
])
def test_publish_certified_preflight_has_no_effects(extra, environment, name):
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import PortablePublicationChecks, publish_certified

    parsed = parse_to_ir({**_legacy_schema(), **extra})
    store, monitor = Mock(), Mock()
    publisher = Mock(check_profile=PortablePublicationChecks, environment=environment, supports_delta_sink=False)
    with pytest.raises(ValueError) as error:
        publish_certified(parsed, target_fqn="gold.orders", run_id=str(uuid4()),
                          publisher=publisher, monitor=monitor, store=store)
    assert str(error.value) == f"Certified publication does not support check '{name}'"
    assert publisher.mock_calls == monitor.mock_calls == store.mock_calls == []


@pytest.mark.parametrize("allow_raw_sql", [False, True])
def test_publish_certified_extracts_with_operator_policy(allow_raw_sql):
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import PortablePublicationChecks, publish_certified
    from skifer.observability.contracts import ContractExtractor

    publisher = Mock(environment={"allow_raw_sql": allow_raw_sql}, check_profile=PortablePublicationChecks)
    parsed = parse_to_ir(_legacy_schema())
    with patch.object(ContractExtractor, "extract", wraps=ContractExtractor().extract) as extract:
        with pytest.raises(ValueError, match="requires a monitor"):
            publish_certified(parsed, target_fqn="gold.orders", run_id=str(uuid4()),
                              publisher=publisher, monitor=None, store=None)
    extract.assert_called_once_with(parsed.raw, allow_raw_sql=allow_raw_sql, _warn_legacy=False)
    publisher.stage.assert_not_called()


def test_core_publish_still_refuses_certified_product_without_effect():
    from unittest.mock import Mock
    from skifer.core.pipeline import PublicationRefused, publish

    connector = Mock()
    with pytest.raises(PublicationRefused, match="data_product"):
        publish(parse_to_ir(_legacy_schema()), connector, "gold.orders", "overwrite")
    assert connector.mock_calls == []


@pytest.fixture
def publication_target(spark):
    target = "default.certified_" + uuid4().hex
    with closing(SqliteCertificationStore(":memory:")) as store:
        publisher = SparkCertifiedPublisher(SparkBackend(spark), store)
        try:
            yield target, store, publisher
        finally:
            for event in store.list_history(target):
                if event.state == "STARTED":
                    spark.sql(f"DROP TABLE IF EXISTS {event.staging_fqn}")
            spark.sql(f"DROP TABLE IF EXISTS {target}")


def test_publish_certified_refuses_foreign_store_before_read_or_stage(spark, publication_target):
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import publish_certified
    from skifer.observability.publication import staging_table_for_run

    target, store, publisher = publication_target
    run_id = str(uuid4())
    with closing(SqliteCertificationStore(":memory:")) as foreign:
        with patch.object(foreign, "get_latest_promoted", wraps=foreign.get_latest_promoted) as lookup:
            with patch.object(publisher, "stage", wraps=publisher.stage) as stage:
                with pytest.raises(ValueError) as caught:
                    publish_certified(parse_to_ir(_legacy_schema()), target_fqn=target, run_id=run_id,
                                      publisher=publisher, monitor=Mock(), store=foreign)
        assert str(caught.value) == "Certified publication requires the publisher's certification store."
        lookup.assert_not_called()
        stage.assert_not_called()
        assert foreign.list_history(target) == store.list_history(target) == []
    assert not spark.catalog.tableExists(staging_table_for_run(target, run_id))
    assert not spark.catalog.tableExists(target)


def test_publish_certified_portable_reads_predecessor_before_stage(spark, publication_target):
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import (
        ConcurrentPublicationConflict, PortablePublicationChecks, publish_certified,
    )

    target, store, publisher = publication_target
    raw = _legacy_schema()
    raw["observability"] = {"volume": {"min_rows": 1}}
    parsed = parse_to_ir(raw)
    definition = canonicalize_contract(parsed)
    frame = spark.sql("SELECT 7 AS id")
    winner_id = str(uuid4())
    first = publisher.stage(frame, target, definition, str(uuid4()))
    _complete_validation(store, first, definition)
    publisher.commit_validated(first, definition, None)

    def competing_stage(source, fqn, contract, run_id):
        assert source is parsed
        winner = publisher.stage(frame, fqn, contract, winner_id)
        _complete_validation(store, winner, contract)
        publisher.commit_validated(winner, contract, first.run_id)
        return publisher.stage(spark.sql("SELECT 9 AS id"), fqn, contract, run_id)

    conflicts = []

    def commit(*args):
        try:
            return publisher.commit_validated(*args)
        except ConcurrentPublicationConflict as exc:
            conflicts.append(exc)
            raise

    portable = Mock(store=store, environment={}, check_profile=PortablePublicationChecks,
                    stage=competing_stage, discard_staging=publisher.discard_staging,
                    commit_validated=Mock(side_effect=commit))
    monitor = Mock()
    monitor.capabilities.dialect = "duckdb"
    monitor.fetch_rows.return_value = [{"row_count": 1}]
    run_id = str(uuid4())
    with pytest.raises(ConcurrentPublicationConflict, match="^Concurrent publication conflict$") as caught:
        publish_certified(parsed, target_fqn=target, run_id=run_id,
                          publisher=portable, monitor=monitor, store=store)
    event = store.get_run(run_id)
    assert caught.value is conflicts[0]
    assert event.state == "STAGED"
    assert not spark.catalog.tableExists(event.staging_fqn)
    assert spark.table(target).collect() == [(7,)]
    assert store.get_latest_promoted(target).run_id == winner_id
    assert event.staging_fqn.split(".")[-1] in monitor.execute_sql_with_metadata.call_args.args[0]
    assert portable.commit_validated.call_args.args[2] == first.run_id
    assert [r.status for r in store.get_check_results(run_id)] == [CheckStatus.PASS]


def test_publish_certified_incomplete_report_cannot_certify(spark, publication_target):
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import publish_certified

    target, store, publisher = publication_target
    monitor = Mock()
    monitor.check_table.side_effect = lambda fqn, *args, **kwargs: MonitorReport(fqn, [])
    raw = _legacy_schema()
    raw.update(keep_all_columns=True, observability={"volume": {"min_rows": 1}})
    parsed = parse_to_ir(raw)
    definition = canonicalize_contract(parsed)
    first = publisher.stage(spark.sql("SELECT 1 AS id"), target, definition, str(uuid4()))
    _complete_validation(store, first, definition)
    publisher.commit_validated(first, definition, None)
    run_id = str(uuid4())
    with patch.object(publisher.backend, "sql", return_value=spark.sql("SELECT 7 AS id")):
        with pytest.raises(ValueError) as caught:
            publish_certified(parsed, target_fqn=target, run_id=run_id,
                              publisher=publisher, monitor=monitor, store=store)
    assert str(caught.value) == f"Validation incomplete for run '{run_id}': report differs from expected checks."
    event = store.get_run(run_id)
    assert event.state == "STAGED"
    assert not spark.catalog.tableExists(event.staging_fqn)
    assert store.get_validation_records(run_id) == []
    assert store.get_latest_promoted(target).run_id == first.run_id
    assert spark.table(target).collect() == [(1,)]


def test_publish_certified_discard_failure_preserves_evaluation_error():
    from unittest.mock import Mock
    from skifer.observability.certified_publisher import SparkPublicationChecks, publish_certified

    publisher = Mock(check_profile=SparkPublicationChecks, environment={})
    publisher.discard_staging.side_effect = OSError("private cleanup detail")
    monitor = Mock()
    original = RuntimeError("evaluation failed")
    monitor.check_table.side_effect = original
    with pytest.warns(RuntimeWarning, match="^OSError$"), pytest.raises(RuntimeError) as caught:
        publish_certified(parse_to_ir(_legacy_schema()), target_fqn="gold.orders", run_id=str(uuid4()),
                          publisher=publisher, monitor=monitor, store=Mock())
    assert caught.value is original
    publisher.discard_staging.assert_called_once_with(publisher.stage.return_value)


def _completeness_pipeline(source):
    from skifer.core.schema_loader import parse_schema

    return parse_to_ir(parse_schema(f"""
data_product: {{id: demo.bridge, version: 1.0.0}}
tables: [{{name: {source}}}]
select_final: [[entity, e], [period, p]]
contract:
  output: {{e: {{}}, p: {{}}}}
  completeness: {{entity_column: e, period_column: p, expected_entities: [B, A]}}
"""))


_COMPLETENESS_SOURCE = """SELECT * FROM VALUES
    ('A', DATE '2026-01-01'), ('A', DATE '2026-01-01'), ('B', DATE '2026-01-02'),
    ('outside', DATE '2026-01-03') AS facts(entity, period)"""


def _verify_completeness(result, store, target, expected):
    from skifer.observability.alerts import AlertDispatcher

    checks = {r.check_type: r for r in store.get_check_results(result.run.run_id)}
    presence = checks["ExpectedEntitiesCheck"]
    assert presence.severity == "critical" and presence.actual_value is None
    if expected == []:
        assert presence.status is CheckStatus.FAIL
        assert result.state == "QUARANTINED"
        assert store.get_latest_promoted(target) is None
    else:
        assert presence.status is CheckStatus.PASS
        assert result.state == "PROMOTED"
        assert store.get_latest_promoted(target).run_id == result.run.run_id
        assert store.get_certification(target).checks_passed
        assert store.list_open_incidents(target) == []
    stored = checks["RowsPerEntityPeriodCheck"]
    public, _ = result.report.results
    assert public.actual_value is public.expected_value is None
    assert public.message == stored.message
    assert stored.check_type == "RowsPerEntityPeriodCheck" and stored.severity == "warning"
    if expected is None:
        assert stored.status is public.status is CheckStatus.ERROR
        assert stored.actual_value is None
        assert stored.message == "Entity-period pair limit exceeded."
    else:
        assert stored.status is public.status is CheckStatus.PASS
        assert stored.actual_value == json.dumps(expected, separators=(",", ":"), sort_keys=True)
        assert stored.message == "Entity-period counts recorded."
    if expected == []:  # The critical presence failure is independently alertable.
        return
    with patch.object(AlertDispatcher, "_send_webhook") as send:
        assert AlertDispatcher().dispatch(result.report, {"webhook_url": "unused"}) == []
        send.assert_not_called()


_EXPECTED_PERIOD_COUNTS = [
    {"entity": e, "period": f"2026-01-0{day}", "rows": count}
    for e, counts in [("A", [2, 0, 0]), ("B", [0, 1, 0])]
    for day, count in enumerate(counts, start=1)
]


@pytest.mark.parametrize(("limit", "empty", "expected"), [
    (6, False, _EXPECTED_PERIOD_COUNTS), (5, False, None), (1, True, []),
])
def test_duckdb_certified_completeness(tmp_path, monkeypatch, limit, empty, expected):
    from skifer_duckdb import DuckDBConnector
    from skifer.observability.certified_publisher import publish_certified
    from skifer.observability.checks import RowsPerEntityPeriodCheck

    pilot = pytest.importorskip("skifer_duckdb.certified_publication", reason="requires the 49.11 certified pilot")
    monkeypatch.setattr(RowsPerEntityPeriodCheck, "_max_pairs", limit)
    target = "main.published"
    with DuckDBConnector(path=str(tmp_path / "atlas.duckdb")) as connector:
        with closing(pilot.DuckDBCertifiedPublisher(connector)) as publisher:
            source = _COMPLETENESS_SOURCE + (" WHERE FALSE" if empty else "")
            connector.execute_sql("CREATE TABLE source AS " + source)
            with patch.object(connector, "fetch_rows", wraps=connector.fetch_rows) as fetch:
                result = publish_certified(_completeness_pipeline("main.source"), target_fqn=target,
                                           run_id=str(uuid4()), publisher=publisher, monitor=connector,
                                           store=publisher.store)
            assert fetch.call_count == 2
            assert all(call.kwargs == {"limit": 1} for call in fetch.call_args_list)
            _verify_completeness(result, publisher.store, target, expected)
            if empty:
                assert not connector.table_exists(target)
            else:
                assert connector.connection.execute("SELECT COUNT(*) FROM main.published").fetchall() == [(4,)]
            if expected == _EXPECTED_PERIOD_COUNTS:
                from skifer.services import GovernanceService, local_request_context

                governance = GovernanceService(publisher.store)
                ctx = local_request_context()
                assert governance.get_control_totals(ctx, target) == {"A": 2, "B": 1}
                connector.execute_sql("DELETE FROM source WHERE entity = 'B'")
                refused = publish_certified(_completeness_pipeline("main.source"), target_fqn=target,
                                            run_id=str(uuid4()), publisher=publisher, monitor=connector,
                                            store=publisher.store)
                assert refused.state == "QUARANTINED"
                assert refused.report.results[-1].status is CheckStatus.FAIL
                assert publisher.store.get_latest_promoted(target).run_id == result.run.run_id
                assert governance.get_control_totals(ctx, target) == {"A": 2, "B": 1}
                assert connector.connection.execute("SELECT COUNT(*) FROM main.published").fetchall() == [(4,)]


def test_spark_certified_completeness(spark, publication_target):
    from skifer.observability.history import SqliteHistoryStore
    from skifer.observability.monitor import DataMonitor

    target, store, publisher = publication_target
    parsed = _completeness_pipeline("facts")
    frame = spark.sql(_COMPLETENESS_SOURCE).selectExpr("entity AS e", "period AS p")
    with closing(SqliteHistoryStore(":memory:")) as history:
        monitor = DataMonitor(publisher.backend, history)
        result = PublicationCoordinator(publisher.backend, monitor, store).publish(
            frame, target, parsed.raw, canonicalize_contract(parsed),
        )
        _verify_completeness(result, store, target, _EXPECTED_PERIOD_COUNTS)
        historical, _ = history.get_latest(result.run.staging_fqn).results
        assert historical.actual_value is None
        assert historical.message == "Entity-period counts recorded."
        assert spark.table(target).count() == 4

        refused = PublicationCoordinator(publisher.backend, monitor, store).publish(
            frame.where("e <> 'B'"), target, parsed.raw, canonicalize_contract(parsed),
        )
        snapshot = store.get_run(refused.run.run_id).quarantine_fqn
        try:
            assert refused.state == "QUARANTINED"
            assert refused.report.results[-1].status is CheckStatus.FAIL
            assert spark.table(snapshot).count() == 3
            assert store.get_latest_promoted(target).run_id == result.run.run_id
            assert spark.table(target).count() == 4
        finally:
            spark.sql(f"DROP TABLE IF EXISTS {snapshot}")
