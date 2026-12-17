"""Plan 51.15. Publish a local copy of the Atlas export through the real DuckDB pilot."""
from contextlib import closing
from dataclasses import replace
import hashlib
from uuid import uuid4

import pytest

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.observability.certification import canonicalize_contract, publication_definition
from skifer.observability.certified_publisher import publish_certified
from skifer.observability.certification_store import DeltaCertificationStore, SqliteCertificationStore
from tests.test_atlas_export_contract import _copy_fixture, _load, _mutate_file, _write_yaml

TARGET = "main.certified_revenue"


@pytest.fixture
def product(tmp_path):
    return _copy_fixture(tmp_path)


@pytest.fixture
def publication(product, tmp_path):
    from skifer_duckdb import DuckDBConnector
    pilot = pytest.importorskip("skifer_duckdb.certified_publication")

    class PublishedRevenueReader(DuckDBConnector):
        def resolve_fqn(self, name):
            if name == "main.atlas_revenu_net":
                return TARGET
            return super().resolve_fqn(name)

    with DuckDBConnector(path=str(tmp_path / "atlas.duckdb")) as connector:
        connector.execute_sql("""
            CREATE TABLE fact_facturation AS SELECT * FROM (VALUES
            ('1', 'A', 'validée', DATE '2026-01-10', 100, 10, 5),
            ('2', 'B', 'validée', DATE '2026-01-10', 200, 20, 10))
            AS invoices(facture_id, entite, statut, date_facture, montant_ttc, montant_taxes, avoirs)
        """)
        connector.execute_sql((product / "views/revenu_net.sql").read_text())
        with closing(pilot.DuckDBCertifiedPublisher(connector)) as publisher:
            parsed = parse_to_ir(load_schema(product / "bridge.yaml"))
            result = publish_certified(parsed, publisher=publisher, monitor=connector,
                                       store=publisher.store, run_id=str(uuid4()), target_fqn=TARGET)
            assert result.state == "PROMOTED"
            yield product, PublishedRevenueReader(connection=connector.connection), publisher.store


def test_published_contract_binds_export(publication):
    root, connector, store = publication
    cert = store.get_certification(TARGET)
    definition = store.get_contract_by_hash("revenu-net", cert.definition_hash)
    assert (definition.contract_id, definition.contract_version) == ("revenu-net", "4.0.0")
    provenance = definition.provenance
    assert (provenance.level, provenance.target) == ("view", "duckdb")
    assert provenance.digest.startswith("sha256:v1:")
    assert hashlib.sha256(definition.canonical_json.encode()).hexdigest() == cert.definition_hash
    parsed = parse_to_ir(load_schema(root / "bridge.yaml"))
    legacy = canonicalize_contract(parsed)
    assert legacy.definition_hash == "b75f623cef46b0d0fdfc753c8d720ed497fa549c0f0b8fb748987c8904efb4a3"
    assert cert.definition_hash != legacy.definition_hash
    assert publication_definition(replace(parsed, raw=dict(parsed.raw)), connector).provenance is None
    manifest = _load(root / "export.yaml")
    manifest["artifacts"].reverse()
    _write_yaml(root / "export.yaml", manifest)
    assert publication_definition(parsed, connector).definition_hash == cert.definition_hash

    class DeltaBackend:
        def append_certification_contract(self, schema, row):
            self.row = row

        def get_certification_contract_by_hash(self, schema, contract_id, definition_hash):
            return self.row

    for registry in (SqliteCertificationStore(":memory:"), DeltaCertificationStore(DeltaBackend())):
        registry.register_contract(definition)
        assert registry.get_contract_by_hash("revenu-net", cert.definition_hash).provenance == provenance


@pytest.mark.parametrize(("change", "error"), [
    ("uncited", "No Atlas model cites pipeline"), ("hash", "hash mismatch"),
    ("replaced", "differs from loaded file"), ("in_memory", "changed since loading"),
])
def test_unproven_file_refused_before_staging(product, change, error):
    from unittest.mock import Mock

    path = product / "bridge.yaml"
    parsed = parse_to_ir(load_schema(path))
    manifest = _load(product / "export.yaml")
    if change == "uncited":
        manifest["models"][0]["pipeline"] = "elsewhere.yaml"
    elif change == "in_memory":
        parsed.raw["tables"][0]["name"] = "other"
    else:
        path.write_bytes(path.read_bytes() + b"\n")
        if change == "replaced":
            manifest["artifacts"][0]["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    _write_yaml(product / "export.yaml", manifest)
    publisher = Mock()
    with pytest.raises(ValueError, match=error):
        publish_certified(parsed, target_fqn=TARGET, run_id=str(uuid4()), publisher=publisher,
                          store=Mock(), monitor=Mock())
    publisher.stage.assert_not_called()


def _runtime(root, connector, store, mode):
    from skifer.semantic.semantic import SemanticEngine
    return SemanticEngine.from_backend(
        connector, models_dir=root / "models", certification_store=store,
        config={"environments": {"DEV": {"semantic_certification_policy": mode}}},
    )


def _query():
    from skifer.semantic.resolver import SemanticQuery
    return SemanticQuery("revenu_net", metrics=["revenu_net"], group_by=["entite"])


def _change(root, connector, field, monkeypatch):
    if field == "engine":
        monkeypatch.setattr(connector, "engine_version", lambda: "different-version")
        return
    manifest = _load(root / "export.yaml")
    if field == "calendar":
        _mutate_file(root, manifest, "calendars/fiscal_nordis.yaml", lambda c: c.update(version="2026.2"))
    elif field == "view":
        from tests.test_atlas_export_contract import _refresh_artifact
        relative = "views/revenu_net.sql"
        with (root / relative).open("a") as stream:
            stream.write("\n-- revised view\n")
        _refresh_artifact(manifest, root, relative)
    _write_yaml(root / "export.yaml", manifest)


@pytest.mark.parametrize("field", ["view", "calendar", "engine"])
def test_changed_provenance_expires_certificate(publication, field, monkeypatch):
    from unittest.mock import patch
    from skifer.semantic.access_policy import SemanticAccessDenied
    from skifer.semantic.resolver import QueryResolver

    root, connector, store = publication
    runtime = _runtime(root, connector, store, "enforce")
    result = runtime.query_with_evidence(_query())
    assert result.evidence.policy.decision == "ALLOW"
    assert len(connector.fetch_rows(result.dataframe, 10)) == 2
    source, = result.evidence.to_dict()["sources"]
    assert (source["certification_level"], source["certification_target"]) == ("view", "duckdb")
    _change(root, connector, field, monkeypatch)
    with patch.object(QueryResolver, "resolve", side_effect=AssertionError("compiled a changed export")) as compile_sql, \
            patch.object(connector, "execute_sql_with_metadata") as execute:
        with pytest.raises(SemanticAccessDenied) as refused:
            runtime.query(_query())
        assert refused.value.reasons == ("PROVENANCE_CHANGED",)
        assert refused.value.decision == "DENY"
        compile_sql.assert_not_called()
        execute.assert_not_called()


def test_warn_and_supervised_after_change(publication, monkeypatch):
    from skifer.semantic.access_policy import SemanticAccessDenied
    from skifer.serving._markdown_renderer import _provenance_block
    from skifer.serving._response_serializer import _provenance_line
    root, connector, store = publication
    _change(root, connector, "engine", monkeypatch)
    result = _runtime(root, connector, store, "warn").query_with_evidence(_query())
    assert len(connector.fetch_rows(result.dataframe, 10)) == 2
    assert result.evidence.policy.decision == "WARN"
    assert result.evidence.policy.reasons == ("PROVENANCE_CHANGED",)
    for render in (_provenance_line, _provenance_block):
        line = render(result.evidence.to_dict())
        assert f"{TARGET} (niveau view, cible duckdb)" in line and "provenance modifiée" in line.lower()
    with pytest.raises(SemanticAccessDenied) as exc:
        _runtime(root, connector, store, "supervised").query(_query())
    assert exc.value.decision == "REQUIRE_HUMAN"


def test_recheck_detects_changed_version(publication, monkeypatch):
    from unittest.mock import patch
    from skifer.semantic.access_policy import SemanticAccessDenied
    from skifer.semantic.resolver import QueryResolver

    root, connector, store = publication
    runtime = _runtime(root, connector, store, "enforce")
    resolve = QueryResolver.resolve

    def change_after_preflight(*args, **kwargs):
        _change(root, connector, "engine", monkeypatch)
        return resolve(*args, **kwargs)

    with patch.object(QueryResolver, "resolve", change_after_preflight), \
            patch.object(connector, "execute_sql_with_metadata") as execute, \
            pytest.raises(SemanticAccessDenied, match="PROVENANCE_CHANGED"):
        runtime.query(_query())
    execute.assert_not_called()


def test_off_skips_provenance_and_store(publication):
    from unittest.mock import Mock, patch
    root, connector, _ = publication
    store = Mock()
    runtime = _runtime(root, connector, store, "off")
    with patch("skifer.semantic.semantic.export_provenance") as digest:
        result = runtime.query_with_evidence(_query())
    assert result.evidence.policy.decision == "ALLOW"
    assert "certification_level" not in result.evidence.to_dict()["sources"][0]
    assert len(connector.fetch_rows(result.dataframe, 10)) == 2
    digest.assert_not_called()
    assert store.mock_calls == []


@pytest.mark.parametrize("failure", ["missing", "legacy", "illegible", "store_error", "missing_manifest"])
def test_unreadable_provenance_is_a_closed_reason(publication, failure, monkeypatch):
    from unittest.mock import patch
    from skifer.semantic.access_policy import SemanticAccessDenied

    root, connector, store = publication
    runtime = _runtime(root, connector, store, "enforce")
    cert = store.get_certification(TARGET)
    stored = store.get_contract_by_hash("revenu-net", cert.definition_hash)
    if failure == "missing_manifest":
        runtime._get_model("revenu_net")
        (root / "export.yaml").unlink()
    else:
        def lookup(contract_id, definition_hash):
            assert (contract_id, definition_hash) == ("revenu-net", cert.definition_hash)
            if failure == "missing":
                return None
            if failure == "legacy":
                return canonicalize_contract(parse_to_ir(load_schema(root / "bridge.yaml")))
            if failure == "illegible":
                return replace(stored, canonical_json="broken")
            raise RuntimeError("private store diagnostic")
        monkeypatch.setattr(store, "get_contract_by_hash", lookup)
    with patch.object(connector, "execute_sql_with_metadata") as execute, pytest.raises(SemanticAccessDenied) as exc:
        runtime.query(_query())
    assert exc.value.reasons == ("PROVENANCE_CHANGED",)
    assert "private store diagnostic" not in str(exc.value)
    execute.assert_not_called()


def test_recheck_expires_joined_atlas_source(publication, monkeypatch):
    from datetime import datetime, timezone
    from unittest.mock import patch
    from skifer.observability.certification_store import RunEvent
    from skifer.semantic.access_policy import SemanticAccessDenied
    from skifer.semantic.resolver import SemanticQuery

    root, connector, store = publication
    runtime = _runtime(root, connector, store, "enforce")
    path = root / "models/entites.yaml"
    directory = _load(path)
    directory["models"][0]["relationships"] = [{
        "name": "entity_revenue", "from_entity": "entite", "to_model": "revenu_net",
        "to_entity": "entite", "cardinality": "one_to_many", "join_type": "left",
        "verified_by_contract": True,
    }]
    _write_yaml(path, directory)
    dataset = "main.atlas_entites"
    run_id = str(uuid4())
    store.append_run_event(RunEvent(run_id, run_id, dataset, "PROMOTED", "directory", "1.0.0",
                                    "directory-definition", datetime.now(timezone.utc), target_fqn=dataset))
    query = SemanticQuery("entites", metrics=["revenu_net.revenu_net"], group_by=["revenu_net.entite", "segment"])
    _change(root, connector, "engine", monkeypatch)
    with patch.object(connector, "execute_sql_with_metadata") as execute, pytest.raises(SemanticAccessDenied) as exc:
        runtime.query(query)
    assert exc.value.reasons == ("PROVENANCE_CHANGED",)
    assert set(exc.value.datasets) == {TARGET, dataset}
    execute.assert_not_called()


def test_legacy_certificate_combines_provenance_and_completeness(publication):
    from datetime import datetime, timezone
    from skifer.observability.certification_store import RunEvent
    from skifer.semantic.access_policy import SemanticAccessDenied

    root, connector, store = publication
    legacy = canonicalize_contract(parse_to_ir(load_schema(root / "bridge.yaml")))
    store.register_contract(legacy)
    run_id = str(uuid4())
    store.append_run_event(RunEvent(run_id, run_id, TARGET, "PROMOTED", legacy.contract_id,
                                    legacy.contract_version, legacy.definition_hash,
                                    datetime.now(timezone.utc), target_fqn=TARGET))
    with pytest.raises(SemanticAccessDenied) as exc:
        _runtime(root, connector, store, "enforce").query(_query())
    assert exc.value.reasons == ("PROVENANCE_CHANGED", "INCOMPLETE_PERIOD")


def test_republication_binds_reported_duckdb_version(publication, monkeypatch):
    import duckdb
    from skifer_duckdb.certified_publication import DuckDBCertifiedPublisher
    from skifer.semantic.access_policy import SemanticAccessDenied

    root, connector, store = publication
    first = store.get_certification(TARGET)
    assert connector.engine_version() == duckdb.__version__
    monkeypatch.setattr(connector, "engine_version", lambda: "next-duckdb-version")
    runtime = _runtime(root, connector, store, "enforce")
    with pytest.raises(SemanticAccessDenied, match="PROVENANCE_CHANGED"):
        runtime.query(_query())
    with closing(DuckDBCertifiedPublisher(connector)) as publisher:
        publish_certified(parse_to_ir(load_schema(root / "bridge.yaml")), publisher=publisher,
                          monitor=connector, store=publisher.store, run_id=str(uuid4()), target_fqn=TARGET)
    second = store.get_certification(TARGET)
    assert first.contract_version == second.contract_version
    assert first.definition_hash != second.definition_hash
    result = runtime.query_with_evidence(_query())
    assert result.evidence.policy.decision == "ALLOW"
    assert result.evidence.sources[0].definition_hash == second.definition_hash
    assert len(connector.fetch_rows(result.dataframe, 10)) == 2
    monkeypatch.undo()
    with pytest.raises(SemanticAccessDenied, match="PROVENANCE_CHANGED"):
        runtime.query(_query())


def test_connector_without_engine_version_is_unpinned():
    from skifer.core.connector import execution_engine_version
    from tests.test_atlas_contract import DuckBackend

    assert execution_engine_version(DuckBackend(None)) == "unpinned"
