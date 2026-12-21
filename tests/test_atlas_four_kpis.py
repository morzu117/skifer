from contextlib import closing
from datetime import date
import json
from pathlib import Path
from uuid import uuid4

import duckdb
import pytest
import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.observability.certified_publisher import publish_certified
from skifer.semantic.resolver import SemanticQuery
from skifer.semantic.semantic import SemanticEngine

ROOT = Path(__file__).parent / "fixtures/atlas/kpi_suite"


def parsed(name):
    return parse_to_ir(load_schema(ROOT / (name + ".yaml")))


def publish(publisher, name, schema=None):
    target = "main." + name.replace("-", "_")
    return publish_certified(schema or parsed(name), monitor=publisher.monitor, store=publisher.store,
                             run_id=str(uuid4()), target_fqn=target, publisher=publisher)


@pytest.fixture
def prepared(tmp_path):
    from skifer_duckdb import DuckDBConnector
    from skifer_duckdb.certified_publication import DuckDBCertifiedPublisher

    with DuckDBConnector(str(tmp_path / "kpis.db")) as connector:
        connector.connection.execute((ROOT / "data.sql").read_text())
        for name in ("couts", "commandes"):
            connector.publish_schema(parsed(name), "main." + name, "overwrite")
        with closing(DuckDBCertifiedPublisher(connector)) as publisher:
            assert publish(publisher, "revenu-net").state == "PROMOTED"
            yield publisher


def test_four_certified_kpis(prepared):
    p = prepared
    engine = SemanticEngine.from_backend(p.monitor, models_dir=str(ROOT / "models"),
                                         certification_store=p.store, config={"environments": {
                                             "DEV": {"semantic_certification_policy": "enforce"}
                                         }})
    # P01 spans two civil months. A earns (120-20-10)+(65-10-5) over two distinct orders.
    # B has no costs. January deliveries in A have one timely line out of two.
    expected = {
        "revenu-net": [("P01", "A", 140), ("P01", "B", 70), ("P02", "A", 35)],
        "marge-brute": [("P01", "A", 90), ("P01", "B", 70), ("P02", "A", 25)],
        "panier-moyen": [("P01", "A", 70), ("P01", "B", 70), ("P02", "A", 35)],
        "taux-de-service": [(date(2025, 12, 1), "A", 1), (date(2026, 1, 1), "A", 0.5),
                            (date(2026, 1, 1), "B", 1)],
    }
    for kpi, values in expected.items():
        name = kpi.replace("-", "_")
        if kpi != "revenu-net":
            assert publish(p, kpi).state == "PROMOTED"
        if kpi in ("marge-brute", "panier-moyen"):
            promoted = p.store.get_latest_promoted("main." + name)
            contract = p.store.get_contract_by_hash(kpi, promoted.definition_hash)
            upstream = p.store.get_latest_promoted("main.revenu_net")
            assert json.loads(contract.canonical_json)["dependencies"] == [{
                "table": "main.revenu_net", "data_product": "revenu-net",
                "version": "4.0.0", "required_version": "4.0.0",
                "definition_hash": upstream.definition_hash,
            }]
        period = "mois" if kpi == "taux-de-service" else "mois_fiscal"
        query = SemanticQuery(name, metrics=[name], group_by=[period, "entite"])
        assert sorted(engine.query(query).fetchall()) == values


def test_duplicate_composite_prevents_basket_publication(prepared):
    prepared.monitor.execute_sql("INSERT INTO main.commandes SELECT * FROM main.commandes WHERE entite = 'B'")
    with pytest.raises(ValueError, match="right side has 1 duplicate keys"):
        publish(prepared, "panier-moyen")
    assert not prepared.monitor.table_exists("main.panier_moyen")
    assert prepared.store.get_latest_promoted("main.panier_moyen") is None


def test_dependency_version_prevents_margin_publication(prepared):
    schema = parsed("marge-brute")
    raw = dict(schema.raw)
    raw["tables"][0]["depends_on"]["version"] = "4.0.1"
    with pytest.raises(ValueError, match="lower version"):
        publish(prepared, "marge-brute", parse_to_ir(raw))
    assert not prepared.monitor.table_exists("main.marge_brute")


def test_component_removed_from_service_model(prepared, tmp_path):
    model = yaml.safe_load((ROOT / "models/taux_de_service.yaml").read_text())
    model["models"][0]["metrics"].pop(0)
    (tmp_path / "taux_de_service.yaml").write_text(yaml.safe_dump(model))
    (tmp_path / "semantic_catalog.yaml").write_bytes((ROOT / "models/semantic_catalog.yaml").read_bytes())
    engine = SemanticEngine.from_backend(prepared.monitor, models_dir=str(tmp_path))
    with pytest.raises(ValueError, match="unknown derived metric component lignes_ok"):
        engine.query(SemanticQuery("taux_de_service", metrics=["taux_de_service"]))


@pytest.mark.parametrize("pipeline", ["revenu-net-calendar", "taux-de-service"])
def test_calendar_certifies_date_identity(prepared, pipeline):
    from skifer.core.dialect import TARGETS
    from skifer.core.sql_compiler import capability_report

    schema = parsed(pipeline)
    for target in TARGETS:
        report = capability_report(schema, target)
        assert report["cast:date_identity"].kind == "supported"
        assert "op:cast" not in report
    assert publish(prepared, pipeline, schema).state == "PROMOTED"


@pytest.mark.parametrize("pipeline,table", [("revenu-net-calendar", "factures"), ("taux-de-service", "livraisons")])
@pytest.mark.parametrize("dtype", ["TIMESTAMP", "VARCHAR"])
def test_calendar_certification_checks_empty_source_before_stage(prepared, pipeline, table, dtype, monkeypatch):
    db = prepared.monitor
    db.execute_sql(f"DELETE FROM {table}")
    db.execute_sql(f"ALTER TABLE {table} ALTER jour TYPE {dtype}")
    monkeypatch.setattr(prepared, "stage", lambda *args: pytest.fail("staging started before type check"))
    with pytest.raises(ValueError, match="calendar_period requires DATE"):
        publish(prepared, pipeline)


def test_duckdb_statement_checks_calendar_type_after_compile(prepared):
    from skifer.core.pipeline import compile

    sql = compile(parsed("revenu-net-calendar"), prepared.monitor)
    prepared.monitor.execute_sql("ALTER TABLE factures ALTER jour TYPE TIMESTAMP")
    with pytest.raises(duckdb.InvalidInputException, match="calendar_period requires DATE"):
        prepared.monitor.execute_sql(sql).fetchall()


def test_civil_identity_proof_keeps_unrelated_cast_conditional(prepared):
    from skifer.core.pipeline import preflight
    from skifer.core.schema_loader import parse_schema

    doc = yaml.safe_load((ROOT / "taux-de-service.yaml").read_bytes())
    doc["tables"][0]["fields"][-1].append(["cast:int"])
    plan = preflight(parse_to_ir(parse_schema(yaml.safe_dump(doc))), prepared.monitor, action="compile")
    assert not plan.ok
    assert "op:cast" in plan.conditions
    assert plan.sql is None
