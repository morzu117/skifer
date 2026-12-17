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
    root = _copy_fixture(tmp_path)
    manifest = _load(root / "export.yaml")
    _mutate_file(root, manifest, "bridge.yaml",
                 lambda p: p.update(data_product={"id": "revenue", "version": "1.0.0"}))
    _mutate_file(root, manifest, "models/revenu_net.yaml",
                 lambda p: p["models"][0].update(table=TARGET))
    _write_yaml(root / "export.yaml", manifest)
    return root


@pytest.fixture
def publication(product, tmp_path):
    from skifer_duckdb import DuckDBConnector
    pilot = pytest.importorskip("skifer_duckdb.certified_publication")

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
            yield product, connector, publisher.store


def test_published_contract_binds_export(publication):
    root, connector, store = publication
    cert = store.get_certification(TARGET)
    definition = store.get_contract_by_hash("revenue", cert.definition_hash)
    provenance = definition.provenance
    assert (provenance.level, provenance.target) == ("view", "duckdb")
    assert provenance.digest.startswith("sha256:v1:")
    assert hashlib.sha256(definition.canonical_json.encode()).hexdigest() == cert.definition_hash
    parsed = parse_to_ir(load_schema(root / "bridge.yaml"))
    legacy = canonicalize_contract(parsed)
    assert legacy.definition_hash == "744cd614badc587cce6f7e03d915ba98d288e353b7601f08a2a608db9bf7c14d"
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
        assert registry.get_contract_by_hash("revenue", cert.definition_hash).provenance == provenance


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
