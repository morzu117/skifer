"""Contract and value tests for the synthetic last-score example from skifer-atlas#270."""
import csv
import hashlib
import json
from pathlib import Path

import duckdb
import pytest
import yaml

from skifer.cli import run_semantic_schema_validate
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import compile_select
from skifer.semantic.output_projection import OutputProjector
from skifer.semantic.resolver import SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from skifer.semantic.validator import SemanticValidator
from tests.test_atlas_contract import DuckBackend
from tests.test_atlas_export_contract import check_export

ROOT = Path(__file__).parent / "fixtures/atlas/last_value"
MODEL = "scores_daily_last"


def test_kpi_reference_is_frozen_and_d1_only_renames_calendar():
    original = (ROOT / "kpi/avg-last-score.yaml").read_bytes()
    assert hashlib.sha256(original).hexdigest() == "029e25be641e903136f7ef6f92cb93cca6a8ff171cf05260821beee72def3ccc"
    assert (ROOT / "kpi/avg-last-score-d1.yaml").read_bytes() == original.replace(b"civil-et", b"civil_et")


def test_synthetic_tiebreak_matches_source_order_and_breaks_no_ties():
    with (ROOT / "data/demo.scores.csv").open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [int(row["cycle_id"]) for row in rows] == list(range(1, 15))
    assert len({(row["ticker"], row["scored_at"][:10], row["scored_at"]) for row in rows}) == len(rows)


def test_export_and_additivity_mutation():
    manifest = yaml.safe_load((ROOT / "export.yaml").read_text())
    assert check_export(ROOT, manifest) == []

    metric = manifest["models"][0]["metrics"][0]
    metric["additivity"] = "additive"
    del metric["non_additive_dimensions"]
    assert check_export(ROOT, manifest) == [("R8", "additivity mismatch: avg_last_score")]


def test_models_validate_through_cli_schema_path():
    assert run_semantic_schema_validate([str(ROOT / "models" / f"{key}.yaml") for key in ("scores", MODEL)]) == 0


@pytest.fixture
def backend():
    with duckdb.connect(":memory:") as connection:
        connection.execute("CREATE SCHEMA demo")
        connection.execute(
            "CREATE TABLE demo.scores AS SELECT ticker, CAST(scored_at AS TIMESTAMP) AS scored_at, "
            "CAST(score AS DOUBLE) AS score, cycle_id FROM read_csv_auto(?)",
            [str(ROOT / "data/demo.scores.csv")],
        )
        bridge = parse_to_ir(parse_schema((ROOT / "bridge.yaml").read_text()))
        relation = f"{bridge.sink['schema']}.{bridge.sink['table']}"
        connection.sql(compile_select(bridge, dialect="duckdb")).to_table(relation)
        yield DuckBackend(connection)


@pytest.fixture
def engine(backend):
    return SemanticEngine.from_backend(backend, models_dir=str(ROOT / "models"), dialect="duckdb")


def test_bridge_projects_the_last_score_rows(backend):
    schema = parse_to_ir(parse_schema((ROOT / "bridge.yaml").read_text()))
    projection = OutputProjector().project(schema)
    assert projection.is_complete
    table_columns = backend.connection.execute("DESCRIBE demo.scores_daily_last").fetchall()
    assert [field.name for field in projection.fields] == [column[0] for column in table_columns]
    model = yaml.safe_load((ROOT / "models/scores_daily_last.yaml").read_text())
    result = SemanticValidator().validate_against_projection(
        model, projection, contract_output=[field.name for field in schema.contract_output],
    )
    assert result.ok, result.errors

    by_day = json.loads((ROOT / "expected.json").read_text())["by_day"]
    rows = backend.connection.execute("SELECT day, ticker, score, entite FROM demo.scores_daily_last").fetchall()
    assert sorted((day.isoformat(), ticker, score, entity) for day, ticker, score, entity in rows) == sorted(
        (day, ticker, score, "demo")
        for day, values in by_day.items() for ticker, score in values["last_scores"].items()
    )


def test_daily_metrics_match_issue_expected(engine):
    rows = engine.query(SemanticQuery(MODEL, metrics=["avg_last_score", "tickers_scored"], group_by=["day"]))
    by_day = json.loads((ROOT / "expected.json").read_text())["by_day"]
    assert sorted(day.isoformat() for day, _, _ in rows) == sorted(by_day)
    for day, average, count in rows:
        expected = by_day[day.isoformat()]
        assert average == pytest.approx(expected["avg_last_score"])
        assert count == expected["tickers_scored"]


def test_cycle_average_by_day_is_refused_before_sql(engine, backend):
    with pytest.raises(SemanticQueryError, match="score_cycle_avg.*semi_additive.*dimension 'scored_at'"):
        engine.query(SemanticQuery("scores", metrics=["score_cycle_avg"], group_by=["day"]))
    assert backend.sql == []


@pytest.mark.parametrize("metric", ["avg_last_score", "tickers_scored"])
def test_period_aggregation_without_pinned_day_is_refused_before_sql(metric, engine, backend):
    with pytest.raises(SemanticQueryError, match=rf"{metric}.*semi_additive.*dimension 'day'"):
        engine.query(SemanticQuery(MODEL, metrics=[metric], date_from="2026-12-01", date_to="2026-12-02"))
    assert backend.sql == []


@pytest.mark.parametrize("metric", ["avg_last_score", "tickers_scored"])
def test_d3_refuses_daily_query_on_original_declaration(metric, backend):
    original = SemanticEngine.from_backend(backend, models_dir=str(ROOT / "original"), dialect="duckdb")
    with pytest.raises(SemanticQueryError, match=rf"{metric}.*non_additive.*above the declared grain.*eq: ticker\."):
        original.query(SemanticQuery(MODEL, metrics=[metric], group_by=["day"]))
    assert backend.sql == []
