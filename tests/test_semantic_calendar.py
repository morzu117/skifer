"""Versioned semantic calendars and date-boundary security tests."""
from __future__ import annotations

import builtins
import os
from types import SimpleNamespace

import pytest
import yaml
import duckdb

from skifer.core.dialect import TARGETS
from skifer.semantic.resolver import (
    QueryResolver,
    SemanticQuery,
    SemanticQueryError,
)
from skifer.semantic.calendar import parse_calendar, resolve_period
from skifer.semantic.planner import SemanticPlanner
from skifer.semantic.semantic import SemanticEngine
from skifer.semantic.validator import SemanticValidator


DECLARED_CALENDAR = {
    "key": "fiscal_fr",
    "version": "2026.1",
    "timezone": "Europe/Paris",
    "grains": ["month"],
    "periods": [
        {"name": "m1", "grain": "month", "value": "2026-01-01", "start": "2026-01-01", "end": "2026-01-31"},
        {"name": "m2", "grain": "month", "value": "2026-02-01", "start": "2026-02-01", "end": "2026-02-28"},
    ],
}


def test_parse_and_resolve_calendar_period():
    calendar = parse_calendar(
        {
            "key": "fiscal_fr",
            "version": "2024.1",
            "periods": [
                {"name": "FY2024_Q3", "start": "2024-10-01", "end": "2024-12-31"}
            ],
        }
    )

    period = resolve_period(calendar, "FY2024_Q3")

    assert period.start.isoformat() == "2024-10-01"
    assert period.end.isoformat() == "2024-12-31"


def test_declared_grain_calendar_parses_and_exposes_value():
    calendar = parse_calendar(DECLARED_CALENDAR)
    assert calendar.grains == ("month",)
    assert calendar.timezone == "Europe/Paris"
    assert calendar.periods[0].value.isoformat() == "2026-01-01"


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda c: c["periods"][1].__setitem__("start", "2026-02-02"), "gap"),
        (lambda c: c["periods"][1].__setitem__("start", "2026-01-31"), "overlap"),
        (lambda c: c["periods"][1].__setitem__("value", "2026-01-01"), "duplicate period values"),
        (lambda c: c["periods"][0].pop("value"), "requires value"),
        (lambda c: c["periods"][0].__setitem__("grain", "quarter"), "declared grains"),
        (lambda c: c.pop("timezone"), "requires timezone"),
    ],
)
def test_declared_grain_calendar_refuses_invalid_sequences(mutate, message):
    payload = yaml.safe_load(yaml.safe_dump(DECLARED_CALENDAR))
    mutate(payload)
    with pytest.raises(ValueError, match=message):
        parse_calendar(payload)


@pytest.mark.parametrize("field", ["timezone", "period_grain", "period_value"])
def test_historical_calendar_refuses_half_format(field):
    payload = {
        "key": "legacy",
        "version": "1",
        "periods": [{"name": "p1", "start": "2026-01-01", "end": "2026-01-31"}],
    }
    if field == "timezone":
        payload["timezone"] = "Europe/Paris"
    else:
        payload["periods"][0][field.removeprefix("period_")] = (
            "month" if field == "period_grain" else "2026-01-01"
        )
    with pytest.raises(ValueError, match="add grains"):
        parse_calendar(payload)


def test_semantic_engine_does_not_load_calendar_at_startup(tmp_path, monkeypatch):
    models_dir = tmp_path / "semantic_models"
    calendars_dir = models_dir / "calendars"
    calendars_dir.mkdir(parents=True)
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump({"models": []}), encoding="utf-8"
    )
    calendar_path = calendars_dir / "fiscal_fr.yaml"
    calendar_path.write_text(
        yaml.safe_dump(
            {
                "key": "fiscal_fr",
                "version": "2024.1",
                "periods": [
                    {
                        "name": "FY2024_Q3",
                        "start": "2024-10-01",
                        "end": "2024-12-31",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    real_open = builtins.open
    opened_calendars: list[str] = []

    def tracking_open(path, *args, **kwargs):
        if os.fspath(path).endswith("fiscal_fr.yaml"):
            opened_calendars.append(os.fspath(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", tracking_open)

    engine = SemanticEngine(SimpleNamespace(), models_dir=str(models_dir))

    assert engine._calendar_cache == {}
    assert opened_calendars == []
    assert engine._get_calendar("fiscal_fr").version == "2024.1"
    assert opened_calendars == [str(calendar_path)]


def test_date_from_injection_is_rejected_before_sql_generation():
    model = {
        "name": "orders",
        "key": "orders",
        "table": "gold.orders",
        "dimensions": [{"name": "order_date", "sql": "order_date", "type": "date"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }
    query = SemanticQuery(
        model_name="orders",
        metrics=["revenue"],
        date_from="2024-01-01' OR '1'='1",
    )

    with pytest.raises(SemanticQueryError, match="Invalid date_from"):
        QueryResolver().resolve(query, model, "main")


def test_period_requires_a_planner():
    model = {
        "name": "orders",
        "table": "gold.orders",
        "dimensions": [{"name": "order_date", "sql": "order_date", "type": "date"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }

    with pytest.raises(SemanticQueryError, match="requires a SemanticPlanner"):
        QueryResolver().resolve(
            SemanticQuery(model_name="orders", period="FY2024_Q3"), model, "main"
        )


def test_resolver_consumes_only_planned_calendar_bounds():
    model = {
        "name": "orders",
        "key": "orders",
        "table": "gold.orders",
        "calendar": "fiscal_fr",
        "dimensions": [{"name": "order_date", "sql": "order_date", "type": "date"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }
    calendar = parse_calendar(
        {
            "key": "fiscal_fr",
            "version": "2024.1",
            "periods": [
                {"name": "FY2024_Q3", "start": "2024-10-01", "end": "2024-12-31"}
            ],
        }
    )

    class Semantic:
        _catalog = {
            "orders": {
                "key": "orders",
                "dimensions": ["order_date"],
                "metrics": ["revenue"],
                "entities": [],
                "related_models": [],
            }
        }

        def _get_model(self, model_key):
            return model

        def get_model_summary(self, model_key):
            return self._catalog[model_key]

        def _get_calendar(self, calendar_key):
            return calendar

    query = SemanticQuery(
        model_name="orders", metrics=["revenue"], period="FY2024_Q3"
    )
    resolved = QueryResolver(SemanticPlanner(Semantic())).resolve(query, model, "main")

    assert "m0.`order_date` >= '2024-10-01'" in resolved.where_clauses
    assert "m0.`order_date` <= '2024-12-31'" in resolved.where_clauses
    assert resolved.full_sql == (
        "SELECT\n    SUM(m0.`amount`) AS revenue\nFROM `main`.`gold`.`orders` AS m0\n"
        "WHERE m0.`order_date` >= '2024-10-01'\n  AND m0.`order_date` <= '2024-12-31'"
    )


def _declared_resolver(*, timezone="Europe/Paris", target="databricks"):
    model = {
        "name": "orders", "key": "orders", "table": "main.orders", "calendar": "fiscal_fr",
        "dimensions": [{"name": "ordered_at", "sql": "ordered_at", "type": "timestamp", **({"timezone": timezone} if timezone else {})}],
        "metrics": [{"name": "orders", "sql": "*", "type": "count"}],
    }
    calendar = parse_calendar(DECLARED_CALENDAR)
    class Semantic:
        _catalog = {"orders": {"key": "orders", "dimensions": ["ordered_at"], "metrics": ["orders"], "entities": [], "related_models": []}}
        def _get_model(self, model_key): return model
        def get_model_summary(self, model_key): return self._catalog[model_key]
        def _get_calendar(self, calendar_key): return calendar
    return QueryResolver(SemanticPlanner(Semantic()), dialect=target), model


@pytest.mark.parametrize("target", TARGETS)
def test_timestamp_period_casts_to_date_on_every_target(target):
    resolver, model = _declared_resolver(target=target)
    sql = resolver.resolve(SemanticQuery("orders", metrics=["orders"], period="m1"), model, None).full_sql
    assert "CAST(" in sql
    assert " AS DATE) >= '2026-01-01'" in sql
    assert " AS DATE) <= '2026-01-31'" in sql


@pytest.mark.parametrize(
    ("timezone", "message"),
    [(None, "declare timezone: Europe/Paris"), ("UTC", "conversion is not supported")],
)
def test_period_timezone_refusal_happens_before_execution(timezone, message):
    resolver, model = _declared_resolver(timezone=timezone)
    compile_calls = []
    resolver.compile_plan = lambda *args, **kwargs: compile_calls.append((args, kwargs))
    with pytest.raises(SemanticQueryError, match=message):
        resolver.resolve(SemanticQuery("orders", metrics=["orders"], period="m1"), model, None)
    assert compile_calls == []


@pytest.mark.parametrize("timezone", [None, "UTC"])
def test_period_timezone_refusal_emits_no_backend_sql(tmp_path, timezone):
    models_dir = tmp_path / "semantic_models"
    (models_dir / "calendars").mkdir(parents=True)
    _, model = _declared_resolver(timezone=timezone)
    (models_dir / "orders.yaml").write_text(
        yaml.safe_dump({"models": [model]}), encoding="utf-8"
    )
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump({"models": [{"key": "orders", "file": "orders.yaml", "dimensions": ["ordered_at"], "metrics": ["orders"]}]}),
        encoding="utf-8",
    )
    (models_dir / "calendars/fiscal_fr.yaml").write_text(
        yaml.safe_dump(DECLARED_CALENDAR), encoding="utf-8"
    )
    class Backend:
        sql = []
        def execute_sql(self, sql):
            self.sql.append(sql)
    backend = Backend()
    engine = SemanticEngine.from_backend(backend, models_dir=str(models_dir))
    with pytest.raises(SemanticQueryError):
        engine.query(SemanticQuery("orders", metrics=["orders"], period="m1"))
    assert backend.sql == []


def test_duckdb_timestamp_on_last_period_day_is_counted():
    resolver, model = _declared_resolver(target="duckdb")
    sql = resolver.resolve(SemanticQuery("orders", metrics=["orders"], period="m1"), model, None).full_sql
    connection = duckdb.connect(":memory:")
    try:
        connection.execute("CREATE TABLE orders (ordered_at TIMESTAMP)")
        connection.execute("INSERT INTO orders VALUES ('2026-01-31 23:30:00'), ('2026-02-01 00:00:00')")
        assert connection.execute(sql).fetchall() == [(1,)]
    finally:
        connection.close()


@pytest.mark.parametrize("timezone", [42, "Europe Paris", "Europe/Paris\n"])
def test_dimension_timezone_is_validated(timezone):
    model = {
        "name": "orders", "table": "orders",
        "dimensions": [{"name": "ordered_at", "sql": "ordered_at", "type": "timestamp", "timezone": timezone}],
        "metrics": [{"name": "orders", "sql": "*", "type": "count"}],
    }
    result = SemanticValidator().validate(model)
    assert not result.ok
    assert any("timezone" in error for error in result.errors)
