"""Tests for the standalone semantic evidence envelope (Plan 29, slice 4.1)."""

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path
import sqlite3
import warnings
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import yaml
import duckdb

from skifer.core.connector import ConnectorCapabilities

from skifer.semantic.resolver import QueryResolver, SemanticQuery
from skifer.semantic.access_policy import (
    CertificationDecision,
    ConsumerContext,
    PolicyEvaluation,
    SemanticAccessDenied,
)
from skifer.semantic.evidence import (
    EvidencePolicy,
    EvidenceRedactionError,
    MissingCertificationSnapshot,
    ExecutionResult,
    MetricEvidence,
    SemanticEvidence,
    SemanticExecutionError,
    SourceEvidence,
    hash_definition,
    hash_sql,
    normalize_sql,
)
from skifer.observability.certification_store import Certification
from skifer.semantic.semantic import SemanticEngine


UTC_NOW = datetime(2026, 9, 4, 12, 30, tzinfo=timezone.utc)


def _evidence(**overrides) -> SemanticEvidence:
    values = {
        "evidence_id": "request-uuid",
        "trace_id": "trace-1",
        "model_keys": ("sales.orders",),
        "metrics": (),
        "dimensions": ("region",),
        "normalized_filters": ({"column": "region", "operator": "eq", "value": "EMEA"},),
        "sources": (
            SourceEvidence(
                dataset="gold.fact_orders",
                contract_id=None,
                contract_version="v1",
                definition_hash="definition-1",
                certification_status="CERTIFIED",
                certified_at=UTC_NOW,
                load_age_seconds=None,
                data_age_seconds=None,
                certification_run_id=None,
            ),
        ),
        "policy": PolicyEvaluation(CertificationDecision.ALLOW, (), UTC_NOW),
        "sql_hash": "not-yet-computed",
        "sql_text": "SELECT secret FROM orders",
        "statement_id": None,
        "compiled_at": UTC_NOW,
        "executed_at": None,
    }
    values.update(overrides)
    return SemanticEvidence(**values)


class FakeBackend:
    def __init__(self):
        self.sql = []

    def execute_sql(self, sql):
        self.sql.append(sql)
        return {"dataframe": True}


def _semantic_engine(tmp_path, *, policy="off", extra_metrics=False, metric_sql="amount"):
    models_dir = tmp_path / "semantic_models"
    models_dir.mkdir()
    metrics = [{"name": "revenue", "sql": metric_sql, "type": "sum"}]
    if extra_metrics:
        metrics += [
            {"name": "order_count", "sql": "order_id", "type": "count"},
            {"name": "unused", "sql": "never_selected", "type": "sum"},
        ]
    (models_dir / "sales_orders.yaml").write_text(
        yaml.safe_dump(
            {
                "models": [
                    {
                        "key": "sales.orders",
                        "table": "gold.fact_orders",
                        "dimensions": [
                            {"name": "region", "sql": "region", "type": "string"}
                        ],
                        "metrics": metrics,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump(
            {
                "models": [
                    {
                        "key": "sales.orders",
                        "file": "sales_orders.yaml",
                        "dimensions": ["region"],
                        "metrics": [item["name"] for item in metrics],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    backend = FakeBackend()
    core = SimpleNamespace(
        db="main",
        env="DEV",
        config={"environments": {"dev": {"semantic_certification_policy": policy}}},
        _get_backend=lambda: backend,
    )
    return SemanticEngine(core, models_dir=str(models_dir)), backend


def _query():
    return SemanticQuery(
        model_name="sales.orders",
        metrics=["revenue"],
        group_by=["region"],
        filters=[{"column": "region", "operator": "eq", "value": "EMEA"}],
    )


def test_public_backend_runtime_executes_without_spark(tmp_path, monkeypatch):
    engine, backend = _semantic_engine(tmp_path)
    import skifer.spark_factory as spark_factory

    def forbid_spark():
        raise AssertionError("Spark must not be initialized")

    monkeypatch.setattr(spark_factory, "get_spark_session", forbid_spark)
    runtime = SemanticEngine.from_backend(
        backend,
        models_dir=str(engine.models_dir),
        catalog="main",
        config={"environments": {"dev": {"semantic_certification_policy": "off"}}},
    )

    result = runtime.query_with_evidence(_query())

    assert result.dataframe == {"dataframe": True}
    assert result.backend is backend
    assert len(backend.sql) == 1
    assert result.evidence.sql_hash == hash_sql(backend.sql[0])


@pytest.mark.parametrize("backend", [None, object()])
def test_public_backend_runtime_refuses_missing_execution_method(backend):
    with pytest.raises(TypeError, match="SQL backend"):
        SemanticEngine.from_backend(backend)


def test_public_backend_runtime_records_target_dialect(tmp_path):
    engine, backend = _semantic_engine(tmp_path)
    runtime = SemanticEngine.from_backend(
        backend,
        models_dir=str(engine.models_dir),
        catalog="main",
        dialect="duckdb",
    )

    evidence = runtime.query_with_evidence(_query()).evidence

    assert evidence.sql_dialect == "duckdb"
    assert evidence.to_dict()["sql_dialect"] == "duckdb"
    assert evidence.sql_hash == hash_sql(backend.sql[0])
    assert '"main"."gold"."fact_orders"' in backend.sql[0]


def test_row_policy_separates_readers_and_attests_policy_without_identity(tmp_path, capsys):
    models_dir = tmp_path / "semantic_models"
    models_dir.mkdir()
    (models_dir / "orders.yaml").write_text(yaml.safe_dump({"models": [{
        "key": "orders", "name": "orders", "table": "gold.orders",
        "base_filter": "active = true",
        "row_policy": {"column": "tenant", "attribute": "tenant"},
        "dimensions": [{"name": "region", "sql": "region", "type": "string"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }]}), encoding="utf-8")
    (models_dir / "semantic_catalog.yaml").write_text(yaml.safe_dump({"models": [{
        "key": "orders", "file": "orders.yaml", "dimensions": ["region"],
        "metrics": ["revenue"],
    }]}), encoding="utf-8")

    class Backend:
        def __init__(self):
            self.db = duckdb.connect(":memory:")
            self.sql = []
            self.db.execute("CREATE SCHEMA gold")
            self.db.execute(
                "CREATE TABLE gold.orders "
                "(tenant VARCHAR, region VARCHAR, amount INTEGER, active BOOLEAN)"
            )
            self.db.execute(
                "INSERT INTO gold.orders VALUES "
                "('A', 'North', 12, true), ('A', 'South', 5, true), "
                "('A', 'North', 50, false), ('B', 'North', 100, true)"
            )

        def execute_sql(self, sql):
            self.sql.append(sql)
            return self.db.execute(sql).fetchall()

    backend = Backend()
    runtime = SemanticEngine.from_backend(
        backend, models_dir=str(models_dir), dialect="duckdb"
    )
    query = SemanticQuery("orders", metrics=["revenue"], group_by=["region"])
    alice = ConsumerContext("alice", "dashboard", user_id="alice", attributes={"tenant": "A"})
    bob = ConsumerContext("bob", "dashboard", user_id="bob", attributes={"tenant": "B"})
    admin = ConsumerContext("admin", "platform_admin", user_id="admin", attributes={"tenant": "A"})

    alice_result = runtime.query_with_evidence(query, consumer_context=alice)
    bob_result = runtime.query_with_evidence(query, consumer_context=bob)
    admin_result = runtime.query_with_evidence(query, consumer_context=admin)
    filtered = runtime.query_with_evidence(
        SemanticQuery("orders", metrics=["revenue"], group_by=["region"],
                      filters=[{"column": "region", "operator": "eq", "value": "North"}]),
        consumer_context=alice,
    )

    assert sorted(alice_result.dataframe) == [("North", 12), ("South", 5)]
    assert bob_result.dataframe == [("North", 100)]
    assert sorted(admin_result.dataframe) == sorted(alice_result.dataframe)
    assert filtered.dataframe == [("North", 12)]
    assert alice_result.evidence.sql_hash != bob_result.evidence.sql_hash
    assert all("tenant" in sql for sql in backend.sql)
    proof = alice_result.evidence.to_dict()
    assert proof["normalized_filters"] == [
        {"model_key": "orders", "column": "base_filter", "operator": "sql",
         "origin": "policy", "definition_hash": hash_definition("active = true")},
        {"model_key": "orders", "column": "tenant", "operator": "eq",
         "origin": "policy", "value": "<redacted>"},
    ]
    assert "'A'" not in str(proof)
    assert "'A'" not in capsys.readouterr().out
    with pytest.raises(EvidenceRedactionError):
        alice_result.evidence.to_dict(include_sql=True)

    before = len(backend.sql)
    with pytest.raises(SemanticAccessDenied) as denied:
        runtime.query_with_evidence(
            query, consumer_context=ConsumerContext("missing", "platform_admin")
        )
    assert denied.value.decision == CertificationDecision.DENY
    assert denied.value.reasons == ("ROW_POLICY_IDENTITY_MISSING",)
    assert len(backend.sql) == before

    def fail_with_sql(sql):
        raise RuntimeError(sql)

    backend.execute_sql = fail_with_sql
    with pytest.raises(SemanticExecutionError) as failed:
        runtime.query_with_evidence(query, consumer_context=alice)
    assert str(failed.value) == "Semantic SQL execution failed."
    assert "'A'" not in str(failed.value.evidence.to_dict())
    backend.db.close()


def test_evidence_json_round_trip_is_utc_and_redacted_by_default():
    payload = _evidence().to_dict()

    assert json.loads(json.dumps(payload)) == payload
    assert payload["compiled_at"] == "2026-09-04T12:30:00+00:00"
    assert payload["sources"][0]["certified_at"] == "2026-09-04T12:30:00+00:00"
    assert "sql_text" not in payload
    assert payload["normalized_filters"] == [
        {"column": "region", "operator": "eq", "value": "<redacted>"}
    ]


def test_evidence_includes_only_requested_sql_and_filter_values():
    payload = _evidence().to_dict(include_sql=True, include_filter_values=True)

    assert payload["sql_text"] == "SELECT secret FROM orders"
    assert payload["normalized_filters"][0] == {
        "column": "region",
        "operator": "eq",
        "value": "EMEA",
    }


def test_evidence_redacts_sensitive_filter_values_even_when_requested():
    evidence = _evidence(
        normalized_filters=(
            {"column": "ssn", "operator": "eq", "value": "123-45-6789"},
            {"column": "region", "operator": "eq", "value": "EMEA"},
        )
    )

    # Even with include_filter_values=True, a pii/restricted column value must
    # never be exposed in evidence; an ordinary column value is shown as asked.
    payload = evidence.to_dict(
        include_filter_values=True, sensitive_columns=frozenset({"ssn"})
    )

    assert payload["normalized_filters"][0]["value"] == "<redacted>"
    assert payload["normalized_filters"][1]["value"] == "EMEA"
    assert EvidencePolicy(sensitive_columns=frozenset({"ssn"})).sensitive_columns == {
        "ssn"
    }


def test_evidence_refuses_naive_datetime():
    with pytest.raises(ValueError, match="compiled_at.*timezone-aware"):
        _evidence(compiled_at=datetime(2026, 9, 4, 12, 30)).to_dict()


def test_evidence_serialization_has_stable_mapping_order():
    evidence = _evidence(
        normalized_filters=(
            {"value": "EMEA", "operator": "eq", "column": "region"},
        )
    )

    assert list(evidence.to_dict(include_filter_values=True)["normalized_filters"][0]) == [
        "column",
        "operator",
        "value",
    ]


def test_evidence_refuses_non_allowlisted_serializer_type():
    with pytest.raises(TypeError, match="sql_hash.*object"):
        _evidence(sql_hash=object()).to_dict()


def test_evidence_is_serializable_without_a_live_spark_session():
    evidence = _evidence()

    assert json.dumps(evidence.to_dict())


def test_failed_evidence_serialization_keeps_its_explicit_partial_status():
    payload = _evidence(execution_status="failed", executed_at=UTC_NOW).to_dict()

    assert payload["execution_status"] == "failed"


def test_query_keeps_returning_the_dataframe(tmp_path):
    engine, backend = _semantic_engine(tmp_path)

    dataframe = engine.query(_query())

    assert dataframe == {"dataframe": True}
    assert len(backend.sql) == 1


def test_query_with_evidence_is_injectable_and_contains_no_sql_by_default(tmp_path):
    engine, _backend = _semantic_engine(tmp_path)
    context = ConsumerContext("consumer", "dashboard", trace_id="trace-42")

    result = engine.query_with_evidence(
        _query(),
        consumer_context=context,
        evidence_id="fixed-request-id",
        compiled_at=UTC_NOW,
    )

    assert result.dataframe == {"dataframe": True}
    assert result.evidence.evidence_id == "fixed-request-id"
    assert result.evidence.trace_id == "trace-42"
    # Slice 4.1 left sql_hash empty; 4.2 fills it in, so assert the stronger
    # property: the hash is present and carries its algorithm and version.
    assert result.evidence.to_dict()["sql_hash"].startswith("sha256:v1:")
    assert "sql_text" not in result.evidence.to_dict()


def test_certification_denial_happens_before_sql_generation(tmp_path, monkeypatch):
    engine, backend = _semantic_engine(tmp_path, policy="enforce")
    calls = []

    def fail_if_resolved(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("SQL must not be generated after a gate denial")

    monkeypatch.setattr(QueryResolver, "resolve", fail_if_resolved)

    with pytest.raises(SemanticAccessDenied):
        engine.query_with_evidence(_query())

    assert calls == []
    assert backend.sql == []


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_floats_are_refused_instead_of_emitting_invalid_json(bad):
    # json.dumps happily writes a bare NaN/Infinity token, which no strict JSON
    # parser accepts — the evidence would be unreadable by its own consumers.
    evidence = _evidence(
        sources=(
            SourceEvidence(
                dataset="gold.orders",
                contract_id=None,
                contract_version=None,
                definition_hash=None,
                certification_status="MISSING",
                certified_at=None,
                load_age_seconds=bad,
                data_age_seconds=None,
                certification_run_id=None,
            ),
        )
    )

    with pytest.raises(ValueError, match="evidence must stay valid JSON"):
        evidence.to_dict()


def test_serialized_evidence_is_readable_by_a_strict_json_parser():
    def reject_constant(token):
        raise AssertionError(f"non-JSON constant emitted: {token}")

    payload = json.dumps(_evidence().to_dict())

    assert json.loads(payload, parse_constant=reject_constant)


# ---------------------------------------------------------------------------
# Slice 4.2 — compilation evidence
# ---------------------------------------------------------------------------


def test_sql_hash_ignores_formatting():
    assert hash_sql("SELECT  a,\n   b\nFROM t") == hash_sql("SELECT a, b FROM t")


def test_sql_hash_does_not_normalize_inside_string_literals():
    # A blanket \s+ collapse would make these two hash alike, attesting two
    # different queries as the same one.
    assert hash_sql("SELECT a FROM t WHERE x = 'a  b'") != hash_sql(
        "SELECT a FROM t WHERE x = 'a b'"
    )
    assert normalize_sql("SELECT   a FROM t WHERE x = 'a  b'") == (
        "SELECT a FROM t WHERE x = 'a  b'"
    )


def test_sql_hash_carries_its_algorithm_and_normalization_version():
    # Without the prefix, a hash computed under a future normalization could be
    # compared against an old one as if they were the same kind of value.
    assert hash_sql("SELECT 1").startswith("sha256:v1:")


@pytest.mark.parametrize(
    "changed",
    [
        ("model", "revenue", "amount * 1.2", "sum"),
        ("model", "revenue", "amount", "avg"),
        ("model", "revenue", "amount", "sum", "status = 'done'"),
    ],
    ids=["formula", "aggregate_type", "inline_filter"],
)
def test_metric_definition_hash_changes_with_the_definition(changed):
    baseline = hash_definition("model", "revenue", "amount", "sum")

    assert hash_definition(*changed) != baseline


def test_compilation_evidence_covers_two_metrics_and_their_source_columns(tmp_path):
    engine, _ = _semantic_engine(tmp_path, extra_metrics=True)

    result = engine.query_with_evidence(
        SemanticQuery(model_name="sales.orders", metrics=["revenue", "order_count"])
    )

    by_name = {metric.name: metric for metric in result.evidence.metrics}
    assert by_name["revenue"].source_columns == ("amount",)
    assert by_name["order_count"].source_columns == ("order_id",)
    assert all(metric.lineage_status == "resolved" for metric in by_name.values())
    # The unselected metric must not ride along into the evidence.
    assert "unused" not in by_name


def test_metric_without_resolvable_lineage_is_marked_not_silently_empty(tmp_path):
    # An empty source_columns alone reads as "this metric has no sources",
    # which is a different claim from "lineage could not be resolved".
    engine, _ = _semantic_engine(tmp_path, metric_sql="")

    result = engine.query_with_evidence(
        SemanticQuery(model_name="sales.orders", metrics=["revenue"])
    )

    assert result.evidence.metrics[0].lineage_status == "unresolved"
    assert result.evidence.metrics[0].source_columns == ()


def test_evidence_sql_hash_covers_the_sql_actually_executed(tmp_path):
    engine, backend = _semantic_engine(tmp_path)

    result = engine.query_with_evidence(_query())

    assert result.evidence.sql_hash == hash_sql(backend.sql[-1])


def test_raw_sql_request_is_refused_rather_than_returning_none(tmp_path):
    # A consumer handed None cannot tell "there was no SQL" from "the SQL was
    # withheld" — the distinction an audit turns on.
    engine, _ = _semantic_engine(tmp_path)

    result = engine.query_with_evidence(_query())

    with pytest.raises(EvidenceRedactionError, match="withheld by the evidence policy"):
        result.evidence.to_dict(include_sql=True)


def test_evidence_policy_defaults_to_disclosing_nothing():
    policy = EvidencePolicy.redacted()

    assert policy.include_sql is False
    assert policy.include_filter_values is False


def test_evidence_policy_opens_sql_and_filter_values_when_asked(tmp_path):
    engine, _ = _semantic_engine(tmp_path)

    result = engine.query_with_evidence(
        _query(),
        evidence_policy=EvidencePolicy(include_sql=True, include_filter_values=True),
    )
    payload = result.evidence.to_dict(include_sql=True, include_filter_values=True)

    assert payload["sql_text"].startswith("SELECT")
    assert payload["normalized_filters"][0]["value"] == "EMEA"


def test_compilation_evidence_is_identical_across_hash_seeds(tmp_path):
    # The lineage subgraph iterates sets internally, so nothing about the
    # evidence may depend on string hash order.
    script = textwrap.dedent(
        """
        import contextlib, io, json, sys, tempfile, datetime, yaml
        from pathlib import Path
        from types import SimpleNamespace
        from skifer.semantic.resolver import SemanticQuery
        from skifer.semantic.semantic import SemanticEngine
        from skifer.semantic.evidence import EvidencePolicy

        directory = Path(tempfile.mkdtemp()) / "sm"
        directory.mkdir(parents=True)
        model = {
            "key": "orders", "table": "gold.orders",
            "dimensions": [{"name": "region", "sql": "region", "type": "string"}],
            "metrics": [
                {"name": "revenue", "sql": "amount", "type": "sum"},
                {"name": "nb", "sql": "order_id", "type": "count"},
            ],
        }
        (directory / "orders.yaml").write_text(yaml.safe_dump({"models": [model]}))
        (directory / "semantic_catalog.yaml").write_text(yaml.safe_dump({"models": [
            {"key": "orders", "file": "orders.yaml",
             "dimensions": ["region"], "metrics": ["revenue", "nb"]}]}))

        class Backend:
            def execute_sql(self, sql):
                return {"df": True}

        core = SimpleNamespace(
            db="main", env="DEV",
            config={"environments": {"dev": {"semantic_certification_policy": "off"}}},
            _get_backend=lambda: Backend(),
        )
        with contextlib.redirect_stdout(io.StringIO()):
            engine = SemanticEngine(core, models_dir=str(directory))
            result = engine.query_with_evidence(
                SemanticQuery(model_name="orders", metrics=["revenue", "nb"],
                              group_by=["region"]),
                evidence_policy=EvidencePolicy(include_sql=True),
                evidence_id="fixed",
                compiled_at=datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc),
            )
            payload = result.evidence.to_dict(include_sql=True)
        payload.pop("executed_at")
        payload.pop("execution_duration_seconds")
        payload["policy"].pop("evaluated_at")
        print(json.dumps(payload, sort_keys=False))
        """
    )
    outputs = set()
    for seed in ("1", "7", "101", "9999"):
        env = os.environ.copy()
        env["PYTHONHASHSEED"] = seed
        outputs.add(
            subprocess.check_output([sys.executable, "-c", script], text=True, env=env)
        )

    assert len(outputs) == 1


# ---------------------------------------------------------------------------
# Slice 4.3 — execution and certification evidence
# ---------------------------------------------------------------------------


class MetadataBackend(FakeBackend):
    def __init__(self, dataframe=None, statement_id="statement-42"):
        super().__init__()
        self.dataframe = dataframe
        self.statement_id = statement_id

    def execute_sql_with_metadata(self, sql):
        self.sql.append(sql)
        return ExecutionResult(
            dataframe=self.dataframe,
            statement_id=self.statement_id,
            metadata={"backend": "test"},
        )


class MutableCertificationStore:
    def __init__(self, certification):
        self.certification = certification

    def get_certification(self, dataset, consumer_class):
        return self.certification


def _install_backend(engine, backend):
    engine.core._get_backend = lambda: backend


def _certification(**overrides):
    values = {
        "dataset": "gold.fact_orders",
        "consumer_class": "dashboard",
        "status": "CERTIFIED",
        "contract_version": "2.1.0",
        "definition_hash": "sha256:contract",
        "certified_at": UTC_NOW,
        "checks_passed": True,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_backend_without_metadata_hook_has_no_statement_id(tmp_path):
    engine, _ = _semantic_engine(tmp_path)

    result = engine.query_with_evidence(_query())

    assert result.evidence.statement_id is None
    assert result.evidence.execution_status == "succeeded"
    assert result.evidence.executed_at.tzinfo is not None


def test_backend_metadata_hook_supplies_statement_id(tmp_path):
    engine, _ = _semantic_engine(tmp_path)
    backend = MetadataBackend(dataframe={"rows": []})
    _install_backend(engine, backend)

    result = engine.query_with_evidence(_query())

    assert result.dataframe == {"rows": []}
    assert result.evidence.statement_id == "statement-42"


def test_empty_result_is_successful_evidence(tmp_path):
    engine, _ = _semantic_engine(tmp_path)
    _install_backend(engine, MetadataBackend(dataframe=[]))

    result = engine.query_with_evidence(_query())

    assert result.dataframe == []
    assert result.evidence.execution_status == "succeeded"


def test_sql_error_carries_failed_partial_evidence_without_backend_message(tmp_path):
    engine, backend = _semantic_engine(tmp_path)
    secret = "customer-email@example.test"

    def fail(_sql):
        raise ValueError(f"invalid customer value {secret}")

    backend.execute_sql = fail

    with pytest.raises(SemanticExecutionError, match=secret) as raised:
        engine.query_with_evidence(
            _query(),
            evidence_policy=EvidencePolicy(
                include_sql=True, include_filter_values=True
            ),
        )

    evidence = raised.value.evidence
    payload = evidence.to_dict(include_sql=True, include_filter_values=True)
    assert evidence.execution_status == "failed"
    assert payload["execution_status"] == "failed"
    assert evidence.execution_error_type == "ValueError"
    assert secret not in json.dumps(payload)
    assert payload["sql_text"].startswith("SELECT")
    assert payload["normalized_filters"][0]["value"] == "EMEA"


def test_certification_expired_at_recheck_prevents_execution(tmp_path):
    engine, backend = _semantic_engine(tmp_path, policy="enforce")
    engine.core.config["environments"]["dev"]["semantic_certification_max_age"] = "1h"
    fresh = _certification(certified_at=UTC_NOW)
    expired = _certification(certified_at=datetime(2026, 9, 4, 9, tzinfo=timezone.utc))

    class ChangingStore:
        def __init__(self):
            self.calls = 0

        def get_certification(self, dataset, consumer_class):
            self.calls += 1
            return fresh if self.calls == 1 else expired

    engine.certification_store = ChangingStore()
    engine._utc_now = lambda: UTC_NOW

    with pytest.raises(SemanticAccessDenied) as raised:
        engine.query_with_evidence(_query())

    assert raised.value.reasons == ("EXPIRED",)
    assert backend.sql == []


def test_warn_decision_and_missing_snapshot_are_recorded(tmp_path):
    engine, _ = _semantic_engine(tmp_path, policy="warn")

    result = engine.query_with_evidence(_query())

    assert result.evidence.policy.decision == CertificationDecision.WARN
    assert result.evidence.sources[0].certification_status == "MISSING"
    assert engine.certification_warning_count == 1


def test_certification_evidence_is_a_frozen_snapshot(tmp_path):
    engine, _ = _semantic_engine(tmp_path, policy="enforce")
    certification = _certification()
    engine.certification_store = MutableCertificationStore(certification)

    evidence = engine.query_with_evidence(_query()).evidence
    certification.status = "REVOKED"
    certification.contract_version = "9.9.9"
    certification.definition_hash = "changed"
    certification.certified_at = datetime(2030, 1, 1, tzinfo=timezone.utc)

    source = evidence.sources[0]
    assert source.certification_status == "CERTIFIED"
    assert source.contract_version == "2.1.0"
    assert source.definition_hash == "sha256:contract"
    assert source.certified_at == UTC_NOW


def test_certification_evidence_uses_the_recheck_snapshot(tmp_path):
    engine, _ = _semantic_engine(tmp_path, policy="enforce")
    preflight = _certification(contract_version="1.0.0")
    recheck = _certification(contract_version="2.0.0")

    class ChangingStore:
        def __init__(self):
            self.calls = 0

        def get_certification(self, dataset, consumer_class):
            self.calls += 1
            return preflight if self.calls == 1 else recheck

    engine.certification_store = ChangingStore()

    result = engine.query_with_evidence(_query())

    assert result.evidence.sources[0].contract_version == "2.0.0"


def test_allow_without_snapshot_fails_closed_when_policy_is_not_off(
    tmp_path, monkeypatch
):
    engine, backend = _semantic_engine(tmp_path, policy="enforce")
    engine._utc_now = lambda: UTC_NOW

    monkeypatch.setattr(
        "skifer.semantic.semantic.evaluate",
        lambda *args, **kwargs: PolicyEvaluation(
            CertificationDecision.ALLOW, (), UTC_NOW
        ),
    )

    with pytest.raises(MissingCertificationSnapshot, match="snapshot missing under ALLOW"):
        engine.query_with_evidence(_query())

    assert backend.sql == []


def test_off_mode_without_certification_is_legitimate(tmp_path):
    engine, _ = _semantic_engine(tmp_path, policy="off")

    result = engine.query_with_evidence(_query())

    assert result.evidence.policy.decision == CertificationDecision.ALLOW
    assert result.evidence.sources[0].certification_status == "NOT_EVALUATED"


def test_duration_uses_monotonic_clock_even_if_wall_clock_moves_back(tmp_path):
    engine, _ = _semantic_engine(tmp_path)
    wall_times = iter(
        [
            datetime(2026, 9, 4, 12, 0, tzinfo=timezone.utc),
            datetime(2026, 9, 4, 11, 0, tzinfo=timezone.utc),
            datetime(2026, 9, 4, 10, 0, tzinfo=timezone.utc),
        ]
    )
    monotonic_times = iter([100.0, 102.5])
    engine._utc_now = lambda: next(wall_times)
    engine._monotonic = lambda: next(monotonic_times)

    result = engine.query_with_evidence(_query(), compiled_at=UTC_NOW)

    assert result.evidence.execution_duration_seconds == 2.5
    assert result.evidence.execution_duration_seconds >= 0


# ---------------------------------------------------------------------------
# Multi-model certification coverage (Plan 29, features 3 + 4 + 6 interaction)
# ---------------------------------------------------------------------------


def _joined_engine(tmp_path, *, certified):
    """orders joined to customers, with a store certifying only `certified`."""
    models_dir = tmp_path / "semantic_models"
    models_dir.mkdir()
    models = [
        {
            "key": "orders",
            "table": "gold.orders",
            "grain": ["order"],
            "dimensions": [{"name": "region", "sql": "region", "type": "string"}],
            "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
            "entities": [
                {"name": "order", "type": "primary", "key": "order_id"},
                {"name": "customer", "type": "foreign", "key": "cid"},
            ],
            "relationships": [
                {
                    "name": "oc",
                    "from_entity": "customer",
                    "to_model": "customers",
                    "to_entity": "customer",
                    "cardinality": "many_to_one",
                    "join_type": "left",
                    "verified_by_contract": True,
                }
            ],
        },
        {
            "key": "customers",
            "table": "gold.customers",
            "dimensions": [{"name": "segment", "sql": "segment", "type": "string"}],
            "metrics": [],
            "entities": [{"name": "customer", "type": "primary", "key": "id"}],
        },
    ]
    for model in models:
        (models_dir / f"{model['key']}.yaml").write_text(
            yaml.safe_dump({"models": [model]}), encoding="utf-8"
        )
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump(
            {
                "models": [
                    {
                        "key": model["key"],
                        "file": f"{model['key']}.yaml",
                        "dimensions": [d["name"] for d in model["dimensions"]],
                        "metrics": [m["name"] for m in model["metrics"]],
                        "entities": [e["name"] for e in model.get("entities", [])],
                        "related_models": [
                            r["to_model"] for r in model.get("relationships", [])
                        ],
                    }
                    for model in models
                ]
            }
        ),
        encoding="utf-8",
    )

    class Store:
        def get_certification(self, dataset, consumer_class="default"):
            return Certification(
                dataset=dataset,
                consumer_class=consumer_class,
                status="CERTIFIED" if dataset in certified else "MISSING",
                contract_version="1.0.0",
                definition_hash="h",
                certified_at=UTC_NOW,
                checks_passed=True,
            )

    backend = FakeBackend()
    core = SimpleNamespace(
        db="main",
        env="DEV",
        config={"environments": {"dev": {"semantic_certification_policy": "enforce"}}},
        _get_backend=lambda: backend,
    )
    return SemanticEngine(core, models_dir=str(models_dir), certification_store=Store())


def _joined_query():
    return SemanticQuery(
        model_name="orders", metrics=["revenue"], group_by=["customers.segment"]
    )


def test_multi_model_query_certifies_all_of_its_datasets(tmp_path):
    engine = _joined_engine(tmp_path, certified={"main.gold.orders", "main.gold.customers"})

    result = engine.query_with_evidence(_joined_query())

    assert [
        (source.dataset, source.certification_status)
        for source in result.evidence.sources
    ] == [("gold.orders", "CERTIFIED"), ("gold.customers", "CERTIFIED")]


def test_uncertified_joined_dataset_is_denied_not_silently_read(tmp_path):
    # The preflight only sees the root model, so an ALLOW decided there covers a
    # strict subset of what a multi-model query reads. Without the plan-wide
    # recheck, `gold.customers` was read under `enforce` having never been
    # certified at all.
    engine = _joined_engine(tmp_path, certified={"main.gold.orders"})

    with pytest.raises(SemanticAccessDenied) as error:
        engine.query_with_evidence(_joined_query())

    assert "gold.customers" in str(error.value)


def test_certification_snapshot_is_frozen_against_later_store_changes(tmp_path):
    engine = _joined_engine(tmp_path, certified={"main.gold.orders", "main.gold.customers"})
    result = engine.query_with_evidence(_joined_query())
    before = result.evidence.to_dict()

    engine.certification_store = None  # the registry moves on

    assert result.evidence.to_dict() == before


# --- Plan 44 S00: certification carried by the metric itself (D4) -----------------

_CANDIDATE_ID = "candidate:v1:0123456789abcdef0123456789abcdef"


def _metric(**overrides) -> MetricEvidence:
    values = {
        "name": "total_amount",
        "model_key": "sales.orders",
        "definition_hash": "definition-1",
        "source_columns": ("gold.fact_orders.amount",),
    }
    values.update(overrides)
    return MetricEvidence(**values)


def test_metric_certification_rejects_unknown_status():
    with pytest.raises(ValueError, match="must be one of CANDIDATE, CERTIFIED; got 'GOLD'"):
        _metric(certification="GOLD")


def test_candidate_metric_requires_candidate_id():
    with pytest.raises(ValueError, match="candidate_id is required when certification is CANDIDATE"):
        _metric(certification="CANDIDATE")


def test_certified_metric_rejects_candidate_id():
    with pytest.raises(ValueError, match="candidate_id must be None when certification is CERTIFIED"):
        _metric(candidate_id=_CANDIDATE_ID)


def test_to_dict_serializes_metric_certification():
    payload = _evidence(
        metrics=(_metric(), _metric(name="n", certification="CANDIDATE", candidate_id=_CANDIDATE_ID))
    ).to_dict()

    assert payload["schema_version"] == "2"
    certified, candidate = payload["metrics"]
    assert certified["certification"] == "CERTIFIED"
    assert certified["candidate_id"] is None
    assert candidate["certification"] == "CANDIDATE"
    assert candidate["candidate_id"] == _CANDIDATE_ID
    json.dumps(payload)


@pytest.mark.parametrize("legacy", [False, True])
def test_execution_contract_and_legacy_backend_are_warning_free(tmp_path, legacy):
    import warnings
    from skifer.core.connector import ExecutionContract, ExecutionResult

    engine, legacy_backend = _semantic_engine(tmp_path)

    class ContractBackend:
        def execute_sql_with_metadata(self, sql):
            return ExecutionResult({"dataframe": True}, statement_id="contract-statement")

    backend = legacy_backend if legacy else ContractBackend()
    assert isinstance(backend, ExecutionContract) is (not legacy)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        runtime = SemanticEngine.from_backend(
            backend, models_dir=str(engine.models_dir), dialect="snowflake",
        )
        result = runtime.query_with_evidence(_query())
    assert not any(issubclass(w.category, DeprecationWarning) for w in caught)
    assert result.dataframe == {"dataframe": True}
    assert result.evidence.sql_dialect == "snowflake"
    if not legacy:
        assert result.evidence.statement_id == "contract-statement"


def test_semantic_engine_rejects_unknown_dialect(tmp_path):
    engine, backend = _semantic_engine(tmp_path)
    with pytest.raises(ValueError, match="oracle"):
        SemanticEngine.from_backend(backend, models_dir=str(engine.models_dir), dialect="oracle")


def test_executed_sql_goes_to_the_debug_log_not_to_stdout(tmp_path, capsys, caplog):
    # Plan 47.6 / D4: on the MCP stdio transport stdout is the protocol channel.
    import logging

    engine, backend = _semantic_engine(tmp_path)
    with caplog.at_level(logging.DEBUG, logger="skifer.semantic.semantic"):
        engine.query_with_evidence(SemanticQuery(
            model_name="sales.orders", metrics=["revenue"], group_by=["region"],
        ))
    executed = backend.sql[-1]
    assert executed not in capsys.readouterr().out
    debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
    assert any(executed in message for message in debug), debug


def _domain_runtime(backend, **kwargs):
    models = Path(__file__).resolve().parents[1] / "examples/14_domain_graph/semantic_models"
    return SemanticEngine.from_backend(backend, models_dir=str(models), **kwargs)


def _domain_query():
    return SemanticQuery(
        "orders", metrics=["revenue"], group_by=["customers.segment"],
        filters=[{"column": "status", "operator": "eq", "value": "DONE"}],
        date_from="2026-01-01",
    )


class DomainConnector(FakeBackend):
    capabilities = ConnectorCapabilities("duckdb", frozenset())

    def __init__(self, names):
        super().__init__()
        self.names = names
        self.resolutions = []

    def resolve_fqn(self, name):
        self.resolutions.append(name)
        return self.names[name]


def test_from_backend_infers_dialect_and_rejects_mismatch():
    backend = DomainConnector({"gold.orders": "Sales.Orders"})
    engine = _domain_runtime(backend)
    assert engine.dialect == "duckdb"
    with pytest.raises(ValueError) as caught:
        _domain_runtime(backend, dialect="databricks")
    assert str(caught.value) == "Explicit dialect 'databricks' conflicts with connector dialect 'duckdb'"
    assert backend.sql == []


def test_legacy_execute_sql_keeps_default():
    backend = FakeBackend()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        engine = _domain_runtime(backend, catalog="main")
        engine.query(_domain_query())
    assert caught == []
    assert engine.dialect == "databricks"
    golden = Path(__file__).parent / "parity/goldens/databricks/semantic_query.sql"
    assert backend.sql[0].encode("utf-8") == golden.read_bytes()


@pytest.fixture
def historical_registry(tmp_path):
    from skifer.observability.certification_store import SqliteCertificationStore

    path = tmp_path / "historical.sqlite"
    store = SqliteCertificationStore(str(path))
    # Row exported from the pre-49.4 SqliteCertificationStore.
    fixture = Path(__file__).parent / "fixtures/plan49/legacy_promotion.sql"
    with sqlite3.connect(path) as db:
        db.executescript(fixture.read_text())
    yield store
    store.close()


_ENFORCE = {"environments": {"dev": {"semantic_certification_policy": "enforce"}}}


def test_homonymous_table_in_other_catalog_cannot_authorize(historical_registry):
    query = SemanticQuery("orders", metrics=["revenue"])
    legacy = FakeBackend()
    runtime = _domain_runtime(legacy, catalog="cat_a", config=_ENFORCE,
                              certification_store=historical_registry)
    assert runtime.query_with_evidence(query).evidence.sources[0].certification_status == "CERTIFIED"
    assert 'FROM `cat_a`.`gold`.`orders`' in legacy.sql[0]

    for backend, catalog in [
        (FakeBackend(), "cat_b"),
        (DomainConnector({"gold.orders": "cat_a.gold.orders"}), "cat_a"),
        (DomainConnector({"gold.orders": "cat_b.gold.orders"}), "cat_b"),
    ]:
        runtime = _domain_runtime(backend, catalog=catalog, config=_ENFORCE,
                                  certification_store=historical_registry)
        with pytest.raises(SemanticAccessDenied):
            runtime.query(query)
        assert backend.sql == []


def test_connector_preserves_case_in_both_gates_sql_and_evidence():
    from tests.test_semantic_certification_gate import StaticStore

    names = {"gold.orders": "CatA.Gold.Orders", "gold.customers": "Clients.Customers"}
    backend = DomainConnector(names)
    store = StaticStore("CERTIFIED")
    runtime = _domain_runtime(backend, catalog="ignored", config=_ENFORCE, certification_store=store)
    evidence = runtime.query_with_evidence(_domain_query()).evidence
    assert backend.resolutions == list(names)
    assert [dataset for dataset, _ in store.calls] == [
        names["gold.orders"], names["gold.orders"], names["gold.customers"],
    ]
    assert [(s.dataset, s.certification_status) for s in evidence.sources] == [
        (dataset, "CERTIFIED") for dataset in names.values()
    ]
    assert 'FROM "CatA"."Gold"."Orders"' in backend.sql[0]
    assert 'JOIN "Clients"."Customers"' in backend.sql[0]


def test_connector_refuses_uncertified_join_before_execution():
    from tests.test_semantic_certification_gate import MappingStore

    names = {"gold.orders": "CatA.Gold.Orders", "gold.customers": "CatB.Gold.Customers"}
    root = names["gold.orders"]
    store = MappingStore({root: Certification(root, "default", "CERTIFIED", "1", "hash", UTC_NOW)})
    backend = DomainConnector(names)
    runtime = _domain_runtime(backend, config=_ENFORCE, certification_store=store)

    with pytest.raises(SemanticAccessDenied) as denied:
        runtime.query(_domain_query())

    assert names["gold.customers"] in denied.value.datasets
    assert backend.resolutions == list(names)
    assert backend.sql == []


def test_explicit_and_candidate_dependencies_use_the_connector_catalog():
    from skifer.candidates.validator import CandidateValidator, ValidationThresholds
    from skifer.semantic.dependencies import SemanticDependency
    from tests.test_semantic_certification_gate import MappingStore

    short = "gold.orders"
    physical = "cat_a.gold.orders"
    certified = Certification(physical, "dashboard", "CERTIFIED", "1", "hash", UTC_NOW)
    store = MappingStore({physical: certified, short: certified})
    backend = DomainConnector({short: "cat_b.gold.orders"})
    runtime = _domain_runtime(backend, catalog="cat_b", config=_ENFORCE, certification_store=store)
    with pytest.raises(SemanticAccessDenied) as denied:
        runtime.enforce_certification_gate("orders", {}, None, deps=(SemanticDependency(short),))
    assert denied.value.datasets == ("cat_b.gold.orders",)

    validator = CandidateValidator(None, runtime, None, thresholds=ValidationThresholds(),
                                   clock=lambda: UTC_NOW)
    candidate = SimpleNamespace(metric_name="revenue", tables_used=(short,))
    assert validator._certification_reason(candidate)["verdict"] == "fail"
    assert backend.resolutions == [short, short]
    assert store.calls == [("cat_b.gold.orders", "dashboard")] * 2
    assert backend.sql == []


def test_direct_constructor_refuses_unproven_short_name_certificate(monkeypatch):
    from tests.test_semantic_certification_gate import FakeCore, MappingStore

    short = "gold.orders"
    store = MappingStore({short: Certification(short, "dashboard", "CERTIFIED", "1", "hash", UTC_NOW)})
    core = FakeCore({"semantic_certification_policy": "enforce"})
    core.db = "cat_b"
    models = Path(__file__).resolve().parents[1] / "examples/14_domain_graph/semantic_models"
    runtime = SemanticEngine(core, str(models), certification_store=store)
    def unexpected_sql(*args, **kwargs):
        pytest.fail("Preflight denial must precede SQL compilation")

    monkeypatch.setattr(QueryResolver, "resolve", unexpected_sql)
    with pytest.raises(SemanticAccessDenied) as denied:
        runtime.query(SemanticQuery("orders", metrics=["revenue"]))
    assert denied.value.reasons == ("MISSING",)
    assert store.calls == [("cat_b.gold.orders", "dashboard")]
    assert core.backend.sql == []


@pytest.mark.parametrize("name", [None, "orders", "a.b.c.d", "gold.", ".gold.orders",
                                  "cat..orders", '"gold".orders', "`cat`.`gold`.`orders`"])
def test_invalid_connector_fqn_is_refused_before_execution(name):
    backend = DomainConnector({"gold.orders": name})
    runtime = _domain_runtime(backend)
    with pytest.raises(ValueError, match="resolve_fqn") as error:
        runtime.query(SemanticQuery("orders", metrics=["revenue"]))
    assert repr(name) in str(error.value)
    assert backend.sql == []


@pytest.mark.parametrize("catalog,expected", [
    (None, "semantic_views.daily"),
    ("memory", "memory.semantic_views.daily"),
])
def test_v1_only_connector_creates_readable_view(catalog, expected, monkeypatch):
    from unittest.mock import Mock
    from tests.fakes.duckdb_connector import DuckDBConnector

    with duckdb.connect() as db:
        db.execute("CREATE SCHEMA gold")
        db.execute("CREATE TABLE gold.orders AS SELECT * FROM (VALUES (3), (4)) AS t(amount)")
        db.execute("CREATE SCHEMA semantic_views")
        backend = DuckDBConnector(connection=db)
        monkeypatch.setattr(backend, "capabilities", ConnectorCapabilities("duckdb", frozenset()))
        publish = Mock(wraps=backend.create_or_replace_view)
        monkeypatch.setattr(backend, "create_or_replace_view", publish)
        config = {"environments": {"dev": {"semantic_certification_policy": "warn"}}}
        engine = _domain_runtime(backend, catalog=catalog, config=config)

        name = engine.create_view(SemanticQuery("orders", metrics=["revenue"]), "daily")

        assert name == expected
        publish.assert_called_once()
        fqn, select = publish.call_args.args
        assert fqn == name
        assert select.startswith("-- skifer semantic definition: ")
        result = backend.execute_sql_with_metadata(f"SELECT revenue FROM {name}")
        assert backend.fetch_rows(result.dataframe, 1) == [{"revenue": 7}]


def test_legacy_non_databricks_view_refused_before_certification():
    from skifer.core.pipeline import PublicationRefused
    from tests.test_semantic_certification_gate import MappingStore

    backend = FakeBackend()
    store = MappingStore({})
    engine = _domain_runtime(backend, dialect="duckdb", config=_ENFORCE, certification_store=store)
    with pytest.raises(PublicationRefused) as exc:
        engine.create_view(SemanticQuery("orders", metrics=["revenue"]), "daily")
    assert str(exc.value) == "Semantic view publication requires create_or_replace_view"
    assert backend.sql == []
    assert store.calls == []


@pytest.mark.parametrize("dry_run", [False, True])
def test_metric_views_refused_before_schema_creation(dry_run):
    from skifer.core.pipeline import PublicationRefused
    from tests.test_semantic_certification_gate import MappingStore

    backend = DomainConnector({"gold.orders": "gold.orders"})
    store = MappingStore({})
    engine = _domain_runtime(backend, config=_ENFORCE, certification_store=store)
    with pytest.raises(PublicationRefused, match="Unity Catalog.*duckdb"):
        engine.publish_metric_views(["orders"], dry_run=dry_run)
    assert backend.sql == []
    assert store.calls == []


def test_incomplete_period_evidence_admits_only_text_keys():
    policy = PolicyEvaluation(CertificationDecision.WARN, ("INCOMPLETE_PERIOD",), UTC_NOW,
                              (("demo", {"actual_value": 987654321}),))
    with pytest.raises(TypeError, match="text entity and period") as error:
        _evidence(policy=policy).to_dict()
    assert "987654321" not in str(error.value)
