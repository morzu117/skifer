"""Query-time completeness over the two DuckDB exports and the promoted SQLite run."""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from skifer.observability.certification_store import RunEvent, SqliteCertificationStore, StoredCheckResult
from skifer.observability.checks import CheckStatus, ContractScope
from skifer.semantic.access_policy import SemanticAccessDenied
from skifer.semantic.resolver import QueryResolver, SemanticQuery
from skifer.serving._markdown_renderer import _provenance_block
from skifer.serving._response_serializer import _provenance_line
from tests.test_atlas_contract import atlas_runtime  # noqa: F401
from tests.test_atlas_manifest import export, _revenue  # noqa: F401
from tests.test_atlas_export_contract import _load, _refresh_artifact, _write_yaml
from tests.test_atlas_last_value import backend, engine, MODEL  # noqa: F401

DAY1 = "2026-12-01"
DAY2 = "2026-12-02"
JAN = "2026-01-01"
FEB = "2026-02-01"
CLOSE = datetime(2026, 12, 5, tzinfo=timezone.utc)
SCORES = "demo.scores_daily_last"
REVENUE = "main.atlas_revenu_net"


def promoted(runtime, dataset, at, records, *, status="PASS", run_id="promoted"):
    from skifer.core.ir import parse_to_ir
    from skifer.core.schema_loader import load_schema
    from skifer.observability.certification import canonicalize_contract
    from skifer.semantic.atlas_export import export_provenance

    store = runtime.certification_store
    definition_hash = "definition"
    if dataset in (REVENUE, SCORES):
        root = Path(runtime.models_dir).parent
        bridge = load_schema(root / "bridge.yaml")
        bridge["data_product"] = {"id": "contract", "version": "1.0.0"}
        provenance = export_provenance(root / "export.yaml", runtime.core._get_backend(),
                                       runtime.dialect, "1.0.0", pipeline="bridge.yaml")
        definition = canonicalize_contract(parse_to_ir(bridge), provenance=provenance)
        store.register_contract(definition)
        definition_hash = definition.definition_hash
    store.append_run_event(RunEvent(run_id, run_id, dataset, "PROMOTED", "contract", "1.0.0",
                                    definition_hash, at, target_fqn=dataset))
    if records is not None:
        store.append_check_results([StoredCheckResult(
            run_id + "-check", run_id, "RowsPerEntityPeriodCheck", ContractScope.DATASET, "warning",
            CheckStatus(status), records if isinstance(records, str) else json.dumps(records), None, "",
        )])


def _rehash(root, path):
    manifest = _load(root / "export.yaml")
    _refresh_artifact(manifest, root, str(path.relative_to(root)))
    _write_yaml(root / "export.yaml", manifest)


def counts(*rows):
    return [dict(entity=e, period=p, rows=n) for e, p, n in rows]


def configure(engine, mode, dataset, at, records, **kwargs):
    engine.core.config = {"environments": {"DEV": {"semantic_certification_policy": mode}}}
    engine._utc_now = lambda: CLOSE + timedelta(days=100)
    engine.certification_store = SqliteCertificationStore(":memory:")
    promoted(engine, dataset, at, records, **kwargs)


def daily(**kwargs):
    return SemanticQuery(MODEL, metrics=["avg_last_score"], group_by=["day"], **kwargs)


@pytest.mark.parametrize(("mode", "decision"), [("enforce", "DENY"), ("supervised", "REQUIRE_HUMAN"),
                                                ("warn", "WARN")])
def test_close_uses_certificate_not_query_clock(engine, backend, mode, decision, caplog, capsys):
    configure(engine, mode, SCORES, CLOSE, counts(("demo", DAY1, 123456789), ("demo", DAY2, 123456789)))
    if mode == "warn":
        result = engine.query_with_evidence(daily())
        assert len(result.dataframe) == 2
        evidence = result.evidence
        assert evidence.policy.decision == decision
        assert engine.certification_warning_count == 1
        payload = evidence.to_dict()
        source, = payload["sources"]
        assert (source["certification_level"], source["certification_target"]) == ("pipeline", "duckdb")
        assert payload["incomplete_periods"] == [{"entity": "demo", "period": DAY2}]
        assert evidence.policy.reasons == ("INCOMPLETE_PERIOD",)
        assert "périodes incomplètes" in _provenance_line(payload)
        assert "Périodes incomplètes" in _provenance_block(payload)
        public = json.dumps(payload)
    else:
        with patch.object(QueryResolver, "resolve", side_effect=AssertionError("compiled before refusal")), \
                pytest.raises(SemanticAccessDenied) as exc:
            engine.query(daily())
        assert exc.value.reasons == ("INCOMPLETE_PERIOD",)
        assert exc.value.decision == decision
        assert backend.sql == []
        public = str(exc.value)
    public += caplog.text + capsys.readouterr().out
    for secret in ("123456789", "actual_value"):
        assert secret not in public


@pytest.mark.parametrize("selection", [
    {"filters": [{"column": "day", "value": DAY1}]},
    {"filters": [{"column": "day", "operator": "in", "value": [DAY1]}]},
    {"filters": [{"column": "day", "operator": "lt", "value": DAY2}]},
    {"date_from": DAY1, "date_to": DAY1},
])
def test_time_filter_is_allowed_at_exact_close(engine, selection):
    configure(engine, "enforce", SCORES, CLOSE, counts(("demo", DAY1, 1), ("demo", DAY2, 1)))
    result = engine.query_with_evidence(daily(**selection))
    assert len(result.dataframe) == 1
    assert result.evidence.to_dict()["incomplete_periods"] == []
    assert result.evidence.policy.decision == "ALLOW"


@pytest.mark.parametrize(("status", "records"), [
    ("PASS", None), ("ERROR", "sensitive-private-number"), ("SKIPPED", "[]"),
    ("PASS", "illegible"), ("PASS", []),
    ("PASS", counts(("demo", DAY1, True), ("demo", DAY2, 987654321))),
])
def test_missing_or_unreadable_counts_fail_closed(engine, backend, status, records):
    configure(engine, "enforce", SCORES, CLOSE, records, status=status)
    with pytest.raises(SemanticAccessDenied, match="INCOMPLETE_PERIOD") as exc:
        engine.query(daily())
    assert backend.sql == []
    assert "987654321" not in str(exc.value)
    engine.core.config["environments"]["DEV"]["semantic_certification_policy"] = "warn"
    evidence = engine.query_with_evidence(daily(filters=[{"column": "day", "value": DAY1}])).evidence
    assert evidence.incomplete_periods == (("demo", DAY1),)


def test_threshold_and_zero_entity_are_scoped(export):
    root, runtime, _ = export
    manifest = _load(root / "export.yaml")
    spec = manifest["models"][0]["completeness"]
    spec["threshold"] = 0.21
    spec["denominator"]["rows_per_entity_period"] = 10
    _write_yaml(root / "export.yaml", manifest)
    configure(runtime, "warn", REVENUE, CLOSE,
              counts(("B", FEB, 0), ("A", FEB, 3), ("B", JAN, 2), ("A", JAN, 3)))
    query = _revenue(group_by=["entite"])
    evidence = runtime.query_with_evidence(query).evidence
    assert evidence.incomplete_periods == (("B", JAN), ("B", FEB))
    query.filters = [{"column": "revenu_net.entite", "operator": "in", "value": ["A"]}]
    result = runtime.query_with_evidence(query)
    assert result.evidence.policy.decision == "ALLOW"
    assert len(result.dataframe) == 1


@pytest.mark.parametrize(("value", "decision"), [("2026-01-26", "ALLOW"), ("2025-12-26", "WARN")])
def test_calendar_matches_only_value_at_requested_grain(export, value, decision):
    root, runtime, _ = export
    path = root / "calendars/fiscal_nordis.yaml"
    calendar = _load(path)
    calendar["periods"][0]["value"] = "2026-01-26"  # also start of m2026_02
    _write_yaml(path, calendar)
    _rehash(root, path)
    january_close = datetime(2026, 1, 28, 23, tzinfo=timezone.utc)
    configure(runtime, "warn", REVENUE, january_close, counts(("A", value, 1), ("B", value, 1)))
    evidence = runtime.query_with_evidence(_revenue(group_by=["entite"])).evidence
    assert evidence.policy.decision == decision


def test_recheck_uses_new_promoted_run(engine, backend):
    configure(engine, "enforce", SCORES, CLOSE, counts(("demo", DAY1, 1)))
    resolve = QueryResolver.resolve

    def promote_then_compile(*args, **kwargs):
        promoted(engine, SCORES, CLOSE + timedelta(seconds=1),
                 counts(("demo", DAY1, 0)), run_id="second")
        return resolve(*args, **kwargs)

    with patch.object(QueryResolver, "resolve", promote_then_compile), \
            pytest.raises(SemanticAccessDenied, match="INCOMPLETE_PERIOD"):
        engine.query(daily())
    assert backend.sql == []


@pytest.mark.parametrize("atlas", [True, False])
def test_models_outside_scope_keep_sql_and_policy(export, atlas):
    root, runtime, backend = export
    path = root / "export.yaml"
    manifest = _load(path)
    del manifest["models"][0]["completeness"]
    _write_yaml(path, manifest)
    query = _revenue(group_by=["entite"]) if atlas else SemanticQuery("entites", metrics=["nombre_entites"])
    dataset = REVENUE if atlas else "main.atlas_entites"
    configure(runtime, "off", dataset, CLOSE, None)
    baseline = runtime.query_with_evidence(query)
    runtime.core.config["environments"]["DEV"]["semantic_certification_policy"] = "enforce"
    result = runtime.query_with_evidence(query)
    assert backend.sql[0] == backend.sql[1]
    assert baseline.evidence.policy == result.evidence.policy
    assert result.evidence.policy.decision == "ALLOW"


def test_off_never_reads_store(engine):
    class Spy:
        calls = []

        def __getattr__(self, attr):
            self.calls.append(attr)
            raise AssertionError(attr)

    spy = Spy()
    engine.certification_store = spy
    assert engine.query_with_evidence(daily()).evidence.policy.decision == "ALLOW"
    assert spy.calls == []


def test_period_filter_checks_only_the_named_interval(export):
    root, runtime, _ = export
    model_path = root / "models/revenu_net.yaml"
    model = _load(model_path)
    model["models"][0]["calendar"] = "fiscal_nordis"
    model["models"][0]["dimensions"][0]["timezone"] = "Europe/Paris"
    _write_yaml(model_path, model)
    _rehash(root, model_path)
    (root / "models/calendars").symlink_to(root / "calendars")
    configure(runtime, "enforce", REVENUE, CLOSE,
              counts(("A", JAN, 1), ("B", JAN, 1), ("A", FEB, 1), ("B", FEB, 0)))
    result = runtime.query_with_evidence(_revenue(group_by=["entite"], period="m2026_01"))
    assert result.evidence.policy.decision == "ALLOW"
    assert len(result.dataframe) == 2


def test_historical_calendar_matches_start_and_dimension_timezone(export):
    root, runtime, _ = export
    path = root / "calendars/fiscal_nordis.yaml"
    calendar = _load(path)
    del calendar["grains"], calendar["timezone"]
    calendar["periods"][0]["start"] = JAN
    _write_yaml(path, calendar)
    _rehash(root, path)
    path = root / "models/revenu_net.yaml"
    model = _load(path)
    model["models"][0]["dimensions"][0]["timezone"] = "America/New_York"
    _write_yaml(path, model)
    _rehash(root, path)
    close = datetime(2026, 1, 29, 5, tzinfo=timezone.utc)
    configure(runtime, "warn", REVENUE, close - timedelta(microseconds=1), counts(("A", JAN, 1), ("B", JAN, 1)))
    query = _revenue(group_by=["entite"])
    assert runtime.query_with_evidence(query).evidence.policy.decision == "WARN"
    promoted(runtime, REVENUE, close, counts(("A", JAN, 1), ("B", JAN, 1)), run_id="new")
    assert runtime.query_with_evidence(query).evidence.policy.decision == "ALLOW"


@pytest.mark.parametrize(("field", "value"), [
    ("delay", "P1M"), ("delay", "P1Y"), ("delay", "P"), ("delay", "P1DT"),
    ("threshold", 0), ("threshold", 1.1), ("threshold", True),
    ("rows_per_entity_period", False), ("rows_per_entity_period", 0), ("rows_per_entity_period", 1.5),
    ("extra", 0),
])
def test_bad_completeness_rejected_on_model_load(export, field, value):
    root, runtime, backend = export
    manifest = _load(root / "export.yaml")
    spec = manifest["models"][0]["completeness"]
    block = spec["denominator"] if field == "rows_per_entity_period" else spec
    block[field] = value
    _write_yaml(root / "export.yaml", manifest)
    with pytest.raises(ValueError, match="R8"):
        runtime._get_model("revenu_net")
    assert not backend.sql and "revenu_net" not in runtime._cache


@pytest.mark.parametrize(("duration", "hours"), [("P1DT12H", 36), ("PT6H", 6), ("P3D", 72)])
def test_manifest_duration_matches_schema_and_runtime(export, duration, hours):
    import jsonschema
    from tests.test_atlas_export_contract import SCHEMA_PATH

    root, runtime, _ = export
    manifest = _load(root / "export.yaml")
    manifest["models"][0]["completeness"]["delay"] = duration
    jsonschema.validate(manifest, _load(SCHEMA_PATH))
    _write_yaml(root / "export.yaml", manifest)
    entry, _ = runtime._atlas_model_entry("revenu_net")
    assert entry.completeness.delay == timedelta(hours=hours)
