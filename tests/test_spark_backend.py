from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from skifer.core.spark_backend import SparkBackend
from skifer.observability.certification import ContractDefinition
from skifer.observability.certification_store import (
    DeltaCertificationStore,
    RunEvent,
    StoredCheckResult,
    ValidationRecord,
)
from skifer.observability.checks import CheckStatus, ContractScope
from skifer.observability.incidents import Incident, IncidentStatus


@pytest.fixture
def incident_store(spark):
    schema = f"skifer_incidents_{uuid4().hex}"
    backend = SparkBackend(spark=spark, is_local=True)
    try:
        yield DeltaCertificationStore(backend, schema=schema), backend, schema
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS `{schema}` CASCADE")


@pytest.fixture
def cert_store(spark):
    schema = f"skifer_certification_{uuid4().hex}"
    backend = SparkBackend(spark=spark, is_local=True)
    try:
        yield DeltaCertificationStore(backend, schema=schema), backend, schema
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS `{schema}` CASCADE")


def test_real_backend_incident_open_dedup_and_resolve(incident_store, spark):
    store, _backend, schema = incident_store
    opened_at = datetime(2026, 9, 11, 12, 0, tzinfo=timezone.utc)
    incident = Incident(
        id="run-1:NullCheck:amount",
        target_fqn="silver.orders",
        run_id="run-1",
        check_name="NullCheck:amount",
        severity="critical",
        status=IncidentStatus.NEW,
        opened_at=opened_at,
    )

    opened = store.open_incident(incident)
    duplicate = store.open_incident(replace(incident, id="run-2", run_id="run-2"))

    assert opened == incident
    assert duplicate == incident
    assert store.get_open_incident("silver.orders", "NullCheck:amount") == incident
    assert spark.table(f"`{schema}`.`incidents`").count() == 1

    resolved = store.update_incident(
        incident.id,
        IncidentStatus.RESOLVED,
        at=datetime(2026, 9, 11, 13, 0, tzinfo=timezone.utc),
        root_cause="recovered",
    )

    assert resolved.status is IncidentStatus.RESOLVED
    assert store.get_open_incident("silver.orders", "NullCheck:amount") is None
    assert store.get_incident(incident.id) == resolved
    assert spark.table(f"`{schema}`.`incidents`").count() == 1


def test_real_backend_incident_filter_values_round_trip_quotes_and_backslashes(
    incident_store,
):
    _store, backend, schema = incident_store
    target_fqn = "silver.team's\\orders"
    check_name = "ValueCheck:owner's\\code"
    incident = Incident(
        id="run-quoted:ValueCheck",
        target_fqn=target_fqn,
        run_id="run-quoted",
        check_name=check_name,
        severity="critical",
        status=IncidentStatus.NEW,
        opened_at=datetime(2026, 9, 11, 12, 0, tzinfo=timezone.utc),
    )

    row = {
        "id": incident.id,
        "target_fqn": incident.target_fqn,
        "run_id": incident.run_id,
        "check_name": incident.check_name,
        "severity": incident.severity,
        "status": incident.status.value,
        "opened_at": incident.opened_at.isoformat(),
        "assignee": None,
        "root_cause": None,
        "resolved_at": None,
    }
    backend.upsert_incident(schema, row)

    assert backend.get_open_incident(schema, target_fqn, check_name) == row


def test_real_backend_run_event_with_all_optional_fqns_none_does_not_crash_inference(
    cert_store,
):
    # A STARTED RunEvent carries target_fqn/staging_fqn/quarantine_fqn unset — a
    # single-row DataFrame built by inference then has a column that is entirely
    # None, which fails with CANNOT_DETERMINE_TYPE. _append_certification must
    # supply an explicit schema instead of relying on inference.
    store, _backend, _schema = cert_store
    event = RunEvent(
        event_id="run-none:STARTED",
        run_id="run-none",
        dataset="gold.kpi_orders",
        state="STARTED",
        contract_id="sales.kpi_orders",
        contract_version="1.0.0",
        definition_hash="sha256:v1:hash",
        occurred_at=datetime(2026, 10, 19, 12, 0, tzinfo=timezone.utc),
        target_fqn=None,
        staging_fqn=None,
        quarantine_fqn=None,
    )

    store.append_run_event(event)

    assert store.get_run("run-none") == event


def test_real_backend_contract_with_optional_fields_none_does_not_crash_inference(
    cert_store,
):
    store, _backend, _schema = cert_store
    definition = ContractDefinition(
        contract_id="sales.kpi_orders",
        contract_version="1.0.0",
        definition_hash="sha256:v1:hash",
        canonical_json="{}",
        data_product_id="sales.kpi_orders",
        owner=None,
    )

    store.register_contract(definition)

    assert store.get_contract("sales.kpi_orders", "1.0.0") == definition


def test_real_backend_check_result_with_none_values_does_not_crash_inference(
    cert_store,
):
    store, _backend, _schema = cert_store
    result = StoredCheckResult(
        event_id="run-none:check-1",
        run_id="run-none",
        check_type="NullCheck",
        scope=ContractScope.ROW,
        severity="critical",
        status=CheckStatus.PASS,
        actual_value=None,
        expected_value=None,
        message="ok",
    )

    store.append_check_results([result])

    assert store.get_check_results("run-none") == [result]


def test_real_backend_validation_record_round_trip_is_idempotent(cert_store, spark):
    store, _backend, schema = cert_store
    record = ValidationRecord(
        event_id="run-validation:manifest",
        run_id="run-validation",
        kind="manifest",
        staging_fqn="_skifer_staging.orders_runvalidation",
        definition_hash="sha256:v1:hash",
        expected_check_ids=["check-1", "check-2"],
        occurred_at=datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc),
    )

    store.append_validation_record(record)
    store.append_validation_record(record)

    assert store.get_validation_records("run-validation") == [record]
    assert spark.table(f"`{schema}`.`validation_records`").count() == 1


# --- first writes racing on a registry table that does not exist yet ----------------

_CHECK_ROW = {
    "event_id": "e", "run_id": "r", "check_type": "NullCheck", "scope": "row",
    "severity": "critical", "status": "PASS", "actual_value": None,
    "expected_value": None, "message": "ok",
}
_INCIDENT_ROW = {
    "id": "e", "target_fqn": "gold.t", "run_id": "r", "check_name": "NullCheck:a",
    "severity": "critical", "status": "NEW", "opened_at": "2026-12-22T14:00:00+00:00",
    "assignee": None, "root_cause": None, "resolved_at": None,
}
_USAGE_ROW = {
    "event_id": "e", "occurred_at": "2026-12-22T14:00:00+00:00", "environment": "DEV",
    "consumer_class": "human", "model_hashes": "[]", "metric_ids": "[]",
    "dimension_ids": "[]", "normalized_filter_shape": "[]", "query_fingerprint": "f",
    "duration_ms": 1, "rows_returned": 1, "bytes_scanned": None, "status": "ok",
}


@pytest.mark.parametrize(
    ("write", "table", "key", "row"),
    [
        ("append_certification_check", "check_results", "event_id", _CHECK_ROW),
        ("append_semantic_usage_event", "semantic_usage_events", "event_id", _USAGE_ROW),
    ],
)
def test_concurrent_first_writes_to_a_new_registry_all_succeed(
    cert_store, spark, monkeypatch, write, table, key, row
):
    # Parallel tasks of one job publish into a catalog without a registry: every
    # writer sees the table missing before any of them has created it.
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from pyspark.sql.catalog import Catalog

    _store, backend, schema = cert_store
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{schema}`")
    writers = 4
    barrier = threading.Barrier(writers)
    seen = threading.local()
    real_exists = Catalog.tableExists

    def exists(self, *args, **kwargs):
        found = real_exists(self, *args, **kwargs)
        if not getattr(seen, "first", False):
            seen.first = True
            barrier.wait(timeout=60)
        return found

    monkeypatch.setattr(Catalog, "tableExists", exists)
    with ThreadPoolExecutor(writers) as pool:
        futures = [
            pool.submit(getattr(backend, write), schema, {**row, key: f"e{index}"})
            for index in range(writers)
        ]
        errors = [future.exception() for future in futures]

    assert errors == [None] * writers
    rows = spark.table(f"`{schema}`.`{table}`").collect()
    assert sorted(item[key] for item in rows) == [f"e{index}" for index in range(writers)]


def test_first_incident_survives_a_table_created_after_the_existence_check(
    cert_store, spark, monkeypatch
):
    from pyspark.sql.catalog import Catalog

    _store, backend, schema = cert_store
    backend.upsert_incident(schema, {**_INCIDENT_ROW, "id": "winner"})
    real_exists = Catalog.tableExists
    answers = iter([False])
    monkeypatch.setattr(
        Catalog, "tableExists",
        lambda self, *a, **k: next(answers, None) is not False and real_exists(self, *a, **k),
    )

    backend.upsert_incident(schema, {**_INCIDENT_ROW, "id": "loser", "check_name": "Other"})

    rows = spark.table(f"`{schema}`.`incidents`").collect()
    assert sorted(row.id for row in rows) == ["loser", "winner"]


def test_append_skips_a_row_the_creation_winner_already_wrote(cert_store, spark, monkeypatch):
    from pyspark.sql.catalog import Catalog

    _store, backend, schema = cert_store
    backend.append_certification_check(schema, _CHECK_ROW)
    real_exists = Catalog.tableExists
    answers = iter([False])  # stale: the winner commits right after this check
    monkeypatch.setattr(
        Catalog, "tableExists",
        lambda self, *a, **k: next(answers, None) is not False and real_exists(self, *a, **k),
    )

    backend.append_certification_check(schema, _CHECK_ROW)

    assert spark.table(f"`{schema}`.`check_results`").count() == 1


@pytest.mark.parametrize("appears", [True, False])
def test_store_table_creation_failure_is_ignored_only_when_the_table_exists(
    monkeypatch, appears
):
    from unittest.mock import MagicMock

    monkeypatch.setattr("skifer.core.spark_backend.time.sleep", lambda _seconds: None)
    spark = MagicMock()
    spark.sql.side_effect = RuntimeError("TABLE_OR_VIEW_ALREADY_EXISTS")
    # Missing before the first attempt and right after it; then the winner commits.
    checks = iter([False, False])
    spark.catalog.tableExists.side_effect = lambda _name: next(checks, appears)
    backend = SparkBackend(spark=None)
    backend._spark = spark

    if appears:
        backend._ensure_store_table("cat.reg", "check_results", "event_id STRING")
        assert spark.sql.call_count == 2
    else:
        with pytest.raises(RuntimeError, match="ALREADY_EXISTS"):
            backend._ensure_store_table("cat.reg", "check_results", "event_id STRING")
        assert spark.sql.call_count == 4


# --- incidents written at the same moment ---------------------------------------------


def _incident(index, check_name):
    return Incident(
        id=f"run-{index}:{check_name}", target_fqn="gold.orders", run_id=f"run-{index}",
        check_name=check_name, severity="critical", status=IncidentStatus.NEW,
        opened_at=datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc),
    )


@pytest.mark.parametrize("same_check", [False, True])
def test_incidents_opened_at_the_same_moment_are_all_recorded(
    incident_store, spark, monkeypatch, same_check
):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    store, backend, schema = incident_store
    store.open_incident(_incident(99, "Seed"))
    writers = 4
    barrier = threading.Barrier(writers)
    seen = threading.local()
    real_upsert = backend.upsert_incident

    def upsert(*args):
        # Every writer has found no open incident before any of them writes.
        if not getattr(seen, "first", False):
            seen.first = True
            barrier.wait(timeout=60)
        real_upsert(*args)

    monkeypatch.setattr(backend, "upsert_incident", upsert)
    incidents = [
        _incident(index, "NullCheck:a" if same_check else f"NullCheck:c{index}")
        for index in range(writers)
    ]
    with ThreadPoolExecutor(writers) as pool:
        opened = list(pool.map(store.open_incident, incidents))

    recorded = {row.id for row in spark.table(f"`{schema}`.`incidents`").collect()}
    assert {item.id for item in opened} == recorded - {"run-99:Seed"}
    assert len(opened) == writers
    assert len(recorded) == (2 if same_check else writers + 1)


def test_incident_write_based_on_a_stale_read_keeps_one_open_incident(incident_store, spark, monkeypatch):
    store, backend, schema = incident_store
    first = store.open_incident(_incident(1, "NullCheck:a"))
    real_read = backend.get_open_incident
    stale = [None]
    monkeypatch.setattr(
        backend, "get_open_incident", lambda *args: stale.pop() if stale else real_read(*args)
    )

    assert store.open_incident(_incident(2, "NullCheck:a")) == first
    assert spark.table(f"`{schema}`.`incidents`").count() == 1


def test_incident_write_based_on_a_stale_read_does_not_reopen(incident_store, monkeypatch):
    from skifer.observability.incidents import InvalidIncidentTransition

    store, backend, schema = incident_store
    at = datetime(2026, 12, 30, 13, 0, tzinfo=timezone.utc)
    incident = store.open_incident(_incident(1, "NullCheck:a"))
    stale_row = backend.get_incident(schema, incident.id)
    resolved = store.update_incident(incident.id, IncidentStatus.RESOLVED, at=at, root_cause="fixed")
    real_read = backend.get_incident
    stale = [stale_row]
    monkeypatch.setattr(
        backend, "get_incident", lambda *args: stale.pop() if stale else real_read(*args)
    )

    with pytest.raises(InvalidIncidentTransition):
        store.update_incident(incident.id, IncidentStatus.ACKNOWLEDGED, at=at)
    assert store.get_incident(incident.id) == resolved
    # Once resolved, the same check can open a new incident.
    assert store.open_incident(_incident(2, "NullCheck:a")).id == "run-2:NullCheck:a"
