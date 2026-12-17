"""Recette locale. Depuis la racine du dépôt : python examples/29_atlas_liaison/run.py."""

from contextlib import closing
from datetime import date, datetime, timezone
from functools import partial
import hashlib
import os
from pathlib import Path
from shutil import copytree
import subprocess
import sysconfig
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.core.sql_compiler import compile_select
from skifer.observability.certification_store import next_run_event_time
from skifer.observability.certified_publisher import publish_certified
from skifer.semantic.access_policy import SemanticAccessDenied
from skifer.semantic.resolver import QueryResolver, SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from skifer.services import GovernanceService, LocalIdentity, SCOPE_CONTRACTS_READ
from skifer_duckdb import DuckDBConnector


ROOT = Path(__file__).resolve().parent
PROJECT = ROOT / "project"
LAST_VALUE = ROOT / "last_value"
PUBLISHED_REVENUE = "reports.revenu_net"


def revenue(**kwargs):
    return SemanticQuery("revenu_net", metrics=["revenu_net"], **kwargs)


def check_revenue(engine):
    monthly = engine.query(revenue(group_by=["mois_fiscal", "entite"]))
    rows = sorted(monthly.fetchall())
    assert rows == [
        (date(2026, 1, 1), "A", 140),
        (date(2026, 1, 1), "B", 180),
        (date(2026, 2, 1), "A", 75),
    ], rows
    for month, entity, amount in rows:
        print(f"{month} {entity} {amount:.2f} EUR")

    try:
        engine.query(revenue())
    except SemanticQueryError as error:
        assert "union_rows" in str(error), error
        print(f"Total refusé : {error}")
    else:
        raise AssertionError("Le total sans entité devait être refusé")

    joined = sorted(engine.query(revenue(group_by=["entite", "entites.segment"])).fetchall())
    assert joined == [("A", "Nord", 215), ("B", "Sud", 180)], joined
    for entity, segment, amount in joined:
        print(f"{entity} {segment} {amount:.2f} EUR")


def check_group(engine, connector):
    all_entities = revenue(group_by=["entite"])
    finance = engine.publish_group_output(all_entities, name="revenu", audience="finance")
    assert finance == "reports.revenu__finance", finance
    rows = connector.execute_sql(f"SELECT * FROM {finance} ORDER BY entite").fetchall()
    assert rows == [("A", 215), ("B", 180)], rows
    print(f"{finance} : {rows[0][1]:.2f} / {rows[1][1]:.2f} EUR")

    try:
        engine.publish_group_output(all_entities, name="revenu", audience="local_a")
    except ValueError as error:
        assert "entities: B" in str(error), error
        assert not connector.table_exists("reports.revenu__local_a")
        print(f"Audience refusée : {error}")
    else:
        raise AssertionError("L’audience local_a ne couvre pas B")

    just_a = revenue(filters=[{"column": "entite", "operator": "eq", "value": "A"}])
    local = engine.publish_group_output(just_a, name="revenu", audience="local_a")
    assert local == "reports.revenu__local_a", local
    rows = connector.execute_sql(f"SELECT * FROM {local}").fetchall()
    assert rows == [(215,)], rows
    print(f"{local} : {rows[0][0]:.2f} EUR")


def check_last_value(connector):
    connector.connection.execute("CREATE SCHEMA demo")
    connector.connection.execute("""
        CREATE TABLE demo.scores AS
        SELECT ticker, scored_at::TIMESTAMP AS scored_at, score::DOUBLE AS score, cycle_id
        FROM read_csv_auto(?)
    """, [str(LAST_VALUE / "data/demo.scores.csv")])
    bridge = parse_to_ir(load_schema(str(LAST_VALUE / "bridge.yaml")))
    target = f"{bridge.sink['schema']}.{bridge.sink['table']}"
    connector.write_table(target, compile_select(bridge, dialect="duckdb"), "overwrite")
    scores = SemanticEngine.from_backend(connector, models_dir=str(LAST_VALUE / "models"))
    query = SemanticQuery("scores_daily_last", metrics=["avg_last_score", "tickers_scored"], group_by=["day"])
    rows = sorted(scores.query(query).fetchall())
    assert rows == [(date(2026, 12, 1), 11 / 3, 3), (date(2026, 12, 2), 19 / 3, 3)], rows
    for day, mean, count in rows:
        print(f"{day} : {mean:.4f} / {count}")


class PublishedRevenueReader(DuckDBConnector):
    """Bind the delivered model to the physical table promoted by the publisher."""

    def resolve_fqn(self, name):
        if name == "main.atlas_revenu_net":
            return PUBLISHED_REVENUE
        return super().resolve_fqn(name)


def expect_denial_before_sql(engine, reader, query, reason):
    with (
        patch.object(QueryResolver, "resolve", side_effect=AssertionError("Compilation SQL inattendue")),
        patch.object(reader, "execute_sql", side_effect=AssertionError("Exécution SQL inattendue")),
    ):
        try:
            engine.query(query)
        except SemanticAccessDenied as error:
            assert (error.decision, error.reasons) == ("DENY", (reason,))
            return f"{error.decision.value} / {error.reasons[0]} avant compilation SQL"
    raise AssertionError(f"La politique enforce devait refuser la requête pour {reason}")


def check_provenance(engine, reader, delivery, january, definition):
    result = engine.query_with_evidence(january)
    assert len(result.dataframe.fetchall()) == 2
    source, = result.evidence.sources
    assert (source.dataset, source.definition_hash) == (PUBLISHED_REVENUE, definition.definition_hash)
    provenance = definition.provenance
    assert (source.certification_level, source.certification_target) == (provenance.level, provenance.target)
    assert (provenance.level, provenance.target) == ("view", "duckdb")
    assert result.evidence.policy.decision == "ALLOW"
    print(f"{definition.contract_id} {definition.contract_version} · niveau {provenance.level}"
          f" · cible {provenance.target} · {result.evidence.policy.decision.value}")
    # The installed DuckDB version varies (CI runs 1.x and 2.x): printed, never promised.
    print(f"Moteur lié au certificat : DuckDB {reader.engine_version()}")

    # Change only the delivered view and its artifact hash in the temporary export.
    manifest_path = delivery / "export.yaml"
    manifest = yaml.safe_load(manifest_path.read_bytes())
    view = manifest["models"][0]["view"]
    path = delivery / view
    sql = path.read_text(encoding="utf-8")
    formula = "montant_ttc - montant_taxes - avoirs"
    assert sql.count(formula) == 1
    path.write_text(sql.replace(formula, "montant_ttc - montant_taxes"), encoding="utf-8")
    artifact, = (item for item in manifest["artifacts"] if item["path"] == view)
    artifact["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    manifest_path.write_text(yaml.safe_dump(manifest, sort_keys=False, allow_unicode=True), encoding="utf-8")
    verdict = expect_denial_before_sql(engine, reader, january, "PROVENANCE_CHANGED")
    print(f"Vue modifiée et manifeste rehaché : {verdict}")


def check_certified_revenue(connector, delivery, models):
    try:
        from skifer_duckdb.certified_publication import DuckDBCertifiedPublisher
    except ModuleNotFoundError as error:
        if error.name != "skifer_duckdb.certified_publication" or os.environ.get("CI"):
            raise
        print("Complétude et provenance ignorées (pilote DuckDB 49.11 absent)")
        return

    bridge = parse_to_ir(load_schema(str(delivery / "bridge.yaml")))
    publication_time = datetime(2026, 2, 15, tzinfo=timezone.utc)
    query_time = datetime(2026, 3, 10, tzinfo=timezone.utc)
    with closing(DuckDBCertifiedPublisher(connector)) as publisher:
        store = publisher.store  # DuckDBCertificationStore in the target database
        # Supply the clock to the normal event sequencer, including promotion.
        with patch(
            "skifer.observability.publication.next_run_event_time",
            partial(next_run_event_time, now=publication_time),
        ):
            publication = publish_certified(
                bridge, target_fqn=PUBLISHED_REVENUE, run_id=str(uuid4()),
                publisher=publisher, monitor=connector, store=store,
            )
        certificate = store.get_certification(PUBLISHED_REVENUE)
        assert publication.state == "PROMOTED"
        assert certificate.run_id == publication.run.run_id
        assert certificate.certified_at.date() == publication_time.date()
        check, = (c for c in store.get_check_results(certificate.run_id) if c.check_type == "RowsPerEntityPeriodCheck")
        assert (check.check_type, check.status) == ("RowsPerEntityPeriodCheck", "PASS")
        print(f"{PUBLISHED_REVENUE} {publication.state} · {check.check_type} {check.status.value}"
              f" · certificat du {certificate.certified_at.date()}")

        governance = GovernanceService(store)
        operator = LocalIdentity.resolve().to_request_context()
        totals = governance.get_control_totals(operator, PUBLISHED_REVENUE)
        assert totals == {"A": 2, "B": 1}
        print(f"Totaux opérateur · A = {totals['A']}, B = {totals['B']}")
        observer = LocalIdentity.resolve(scopes=frozenset({SCOPE_CONTRACTS_READ})).to_request_context()
        observed = dict(connector.connection.execute(
            "SELECT entite, COUNT(*) FROM reports.revenu_net GROUP BY entite"
        ).fetchall())
        for sample, expected in [(observed, "complete"), ({"A": observed["A"]}, "partial")]:
            verdict = governance.verify_control_totals(observer, PUBLISHED_REVENUE, sample)
            assert verdict == {"dataset": PUBLISHED_REVENUE, "verdict": expected,
                               "certified_at": certificate.certified_at.isoformat()}
            print(f"Vérification lecteur · {verdict['verdict']}")

        reader = PublishedRevenueReader(connection=connector.connection)
        environment = {"semantic_certification_policy": "warn"}
        engine = SemanticEngine.from_backend(
            reader, models_dir=str(models), certification_store=store,
            config={"environments": {"DEV": environment}}, utc_now=lambda: query_time,
        )
        grain = ["mois_fiscal", "entite"]
        unfiltered = revenue(group_by=grain)
        result = engine.query_with_evidence(unfiltered)
        assert len(result.dataframe.fetchall()) == 3
        evidence = result.evidence
        source, = evidence.sources
        assert (source.dataset, source.certified_at) == (PUBLISHED_REVENUE, certificate.certified_at)
        assert (evidence.policy.decision, evidence.policy.reasons) == ("WARN", ("INCOMPLETE_PERIOD",))
        assert evidence.incomplete_periods == (("A", "2026-02-01"), ("B", "2026-02-01"))
        periods = ", ".join(f"{entity}/{period}" for entity, period in evidence.incomplete_periods)
        print(f"Sans filtre : {evidence.policy.decision.value} / {evidence.policy.reasons[0]} · {periods}")

        january = revenue(
            group_by=grain, filters=[{"column": "mois_fiscal", "operator": "eq", "value": "2026-01-01"}],
        )
        result = engine.query_with_evidence(january)
        assert sorted(result.dataframe.fetchall()) == [(date(2026, 1, 1), "A", 140), (date(2026, 1, 1), "B", 180)]
        assert result.evidence.policy.decision == "ALLOW" and not result.evidence.incomplete_periods
        print(f"Janvier seul : {result.evidence.policy.decision.value}")

        environment["semantic_certification_policy"] = "enforce"
        verdict = expect_denial_before_sql(engine, reader, unfiltered, "INCOMPLETE_PERIOD")
        print(f"Enforce sans filtre : {verdict}")

        definition = store.get_contract_by_hash(bridge.data_product.id, certificate.definition_hash)
        check_provenance(engine, reader, delivery, january, definition)


def main():
    # Recette only: ATLAS_EXPORT replays a fresh `atlas export` instead of the frozen
    # fixture, and RECETTE_DUCKDB keeps the published file for `atlas certificate check`.
    export = Path(os.environ.get("ATLAS_EXPORT") or ROOT / "export").resolve()
    kept = os.environ.get("RECETTE_DUCKDB")
    if kept and Path(kept).exists():
        raise SystemExit(f"RECETTE_DUCKDB existe déjà : {kept}")
    cli = Path(sysconfig.get_path("scripts")) / "skifer"
    subprocess.run([cli, "atlas", "check-export", str(export)], check=True)
    print("Export Atlas valide")
    with TemporaryDirectory() as work, DuckDBConnector(path=kept or str(Path(work) / "recette.duckdb")) as connector:
        # Assemble the delivery and its project-owned siblings for the lazy model loader.
        delivery = copytree(export, Path(work) / "delivery")
        models = copytree(PROJECT / "models", delivery / "models", dirs_exist_ok=True)
        connector.connection.execute((PROJECT / "data.sql").read_text(encoding="utf-8"))
        connector.connection.execute((delivery / "views/revenu_net.sql").read_text(encoding="utf-8"))
        connector.connection.execute("CREATE SCHEMA reports")
        engine = SemanticEngine.from_backend(connector, models_dir=str(models), config={
            "environments": {"DEV": {
                "semantic_views_schema": "reports",
                "group_output": {"montage": "single_provider", "audiences": {
                    "finance": {"entities": ["A", "B"]}, "local_a": {"entities": ["A"]},
                }},
            }},
        })
        check_revenue(engine)
        check_group(engine, connector)
        check_last_value(connector)
        check_certified_revenue(connector, delivery, models)


if __name__ == "__main__":
    main()
