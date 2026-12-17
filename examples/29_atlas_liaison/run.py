"""Recette locale. Depuis la racine du dépôt : python examples/29_atlas_liaison/run.py."""

from datetime import date
from pathlib import Path
from shutil import copytree
import subprocess
import sysconfig
from tempfile import TemporaryDirectory

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.core.sql_compiler import compile_select
from skifer.semantic.resolver import SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from skifer_duckdb import DuckDBConnector


ROOT = Path(__file__).resolve().parent
PROJECT = ROOT / "project"
LAST_VALUE = ROOT / "last_value"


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


def main():
    cli = Path(sysconfig.get_path("scripts")) / "skifer"
    subprocess.run([cli, "atlas", "check-export", "export/"], cwd=ROOT, check=True)
    print("Export Atlas valide")
    with TemporaryDirectory() as work, DuckDBConnector() as connector:
        # Assemble the delivery and its project-owned siblings for the lazy model loader.
        delivery = copytree(ROOT / "export", Path(work) / "delivery")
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


if __name__ == "__main__":
    main()
