"""Calendar binding on the 51.12 D facts, with the original day join as oracle."""
from datetime import date
from pathlib import Path
from shutil import copytree

import duckdb
import jsonschema
import pytest
import sqlglot
import yaml

from skifer.core.ir import parse_to_ir
from skifer.core.json_schema import generate_json_schema
from skifer.core.schema_loader import load_schema, parse_schema
from skifer.core.sql_compiler import compile_select, definition_hash
from skifer.observability.certification import canonicalize_contract
from skifer.semantic.output_projection import OutputProjector

ROOT = Path(__file__).parent / "fixtures/atlas/kpi_suite"
PIPELINE = "revenu-net-calendar.yaml"
CALENDAR = "calendars/fiscal_nordis.yaml"
EXPECTED = [(date(2026, 1, 1), "A", 140), (date(2026, 1, 1), "B", 70),
            (date(2026, 2, 1), "A", 35)]


def revenue_pipeline(root=ROOT):
    return parse_to_ir(load_schema(root / PIPELINE))


def test_calendar_revenue_three_ways(spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    parsed = revenue_pipeline()
    with duckdb.connect() as db:
        db.execute((ROOT / "data.sql").read_text())
        db.execute("INSERT INTO factures VALUES ('2025-12-25','A','validee',99,0,0),"
                   "(NULL,'A','validee',99,0,0), ('2026-02-26','A','validee',99,0,0)")
        legacy = parse_to_ir(load_schema(ROOT / "revenu-net.yaml"))
        oracle = db.execute(compile_select(legacy, dialect="duckdb")).fetchall()
        periods = {"P01": date(2026, 1, 1), "P02": date(2026, 2, 1)}
        assert sorted((periods[p], entity, net) for p, entity, net in oracle) == EXPECTED
        assert sorted(db.execute(compile_select(parsed, dialect="duckdb")).fetchall()) == EXPECTED

        facts = spark.createDataFrame(db.execute("SELECT * FROM factures").fetchall(),
                                      "jour date, entite string, statut string, ttc decimal(12,2), "
                                      "taxes decimal(12,2), avoirs decimal(12,2)")
        facts.createOrReplaceTempView("calendar_factures")
        try:
            document = yaml.safe_load((ROOT / PIPELINE).read_bytes())
            document["tables"][0]["name"] = "calendar_factures"
            schema = parse_schema(yaml.safe_dump(document), base_dir=ROOT)
            df = _make_engine(SparkBackend(spark=spark, is_local=True)).process_schema(schema)
            assert sorted(map(tuple, df.collect())) == EXPECTED
            query = compile_select(parsed, resolve_table=lambda _: "calendar_factures", dialect="databricks")
            assert sorted(map(tuple, spark.sql(query).collect())) == EXPECTED
        finally:
            spark.catalog.dropTempView("calendar_factures")


def test_closed_render_and_json_schema():
    document = yaml.safe_load((ROOT / PIPELINE).read_bytes())
    schema = generate_json_schema()
    jsonschema.validate(document, schema)
    document["calendar_period"][0]["sql"] = "CURRENT_DATE"
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(document, schema)
    for target, reader in (("fabric", "tsql"), ("databricks", "spark"), ("duckdb", "duckdb")):
        tree = sqlglot.parse_one(compile_select(revenue_pipeline(), dialect=target), read=reader)
        assert any(len(case.args["ifs"]) == 2 for case in tree.find_all(sqlglot.exp.Case))


@pytest.mark.parametrize("change,message", [
    ("undefined grain", "grain"), ("overlap", "overlap"), ("gap", "gap"), ("invalid date", "ISO date"),
    ("timestamp", "timestamp"), ("untyped", "DATE"), ("unsafe key", "SQL identifier"),
    ("wrong key", "key/grain"), ("existing target", "already exists"), ("unknown field", "exactly"),
])
def test_load_refusals(tmp_path, change, message):
    root = tmp_path / "pipeline"
    copytree(ROOT, root)
    doc = yaml.safe_load((root / PIPELINE).read_text())
    calendar = yaml.safe_load((root / CALENDAR).read_text())
    binding = doc["calendar_period"][0]
    if change == "undefined grain":
        binding["grain"] = "quarter"
    elif change == "overlap":
        calendar["periods"][1]["start"] = "2026-01-25"
    elif change == "gap":
        calendar["periods"][1]["start"] = "2026-01-27"
    elif change == "invalid date":
        calendar["periods"][0]["end"] = "2026-02-30"
    elif change == "timestamp":
        doc["tables"][0]["fields"][0][2] = ["cast:timestamp"]
    elif change == "untyped":
        del doc["tables"][0]["fields"]
    elif change == "unsafe key":
        binding["calendar"] = "../fiscal_nordis"
    elif change == "wrong key":
        calendar["key"] = "other"
    elif change == "existing target":
        binding["target"] = "entite"
    else:
        binding["expr"] = "now()"
    (root / CALENDAR).write_text(yaml.safe_dump(calendar))
    with pytest.raises(ValueError, match=message):
        parse_schema(yaml.safe_dump(doc), base_dir=root)


def test_one_day_mutation_breaks_revenue_oracle_and_changes_hashes(tmp_path):
    root = tmp_path / "pipeline"
    copytree(ROOT, root)
    calendar = yaml.safe_load((root / CALENDAR).read_text())
    # Put the last January sale on the first day of period two.
    calendar["periods"][0]["end"] = "2026-01-28"
    calendar["periods"][1]["start"] = "2026-01-29"
    (root / CALENDAR).write_text(yaml.safe_dump(calendar))
    before = revenue_pipeline(root)
    calendar["periods"][0]["end"] = "2026-01-29"
    calendar["periods"][1]["start"] = "2026-01-30"
    (root / CALENDAR).write_text(yaml.safe_dump(calendar))
    after = revenue_pipeline(root)
    with duckdb.connect() as db:
        db.execute((ROOT / "data.sql").read_text())
        assert sorted(db.execute(compile_select(before, dialect="duckdb")).fetchall()) == EXPECTED
        assert sorted(db.execute(compile_select(after, dialect="duckdb")).fetchall()) == [
            (date(2026, 1, 1), "A", 175), (date(2026, 1, 1), "B", 70)]
    assert canonicalize_contract(before).definition_hash != canonicalize_contract(after).definition_hash
    assert OutputProjector().project(before).definition_hash != OutputProjector().project(after).definition_hash
    assert definition_hash(compile_select(before)) != definition_hash(compile_select(after))
    legacy = parse_to_ir(load_schema(ROOT / "revenu-net.yaml"))
    assert canonicalize_contract(legacy).definition_hash == "606c00295398840b82155ec80235a8c1f0b436302db7db0e2e171fbd45a907f4"
    assert OutputProjector().project(legacy).definition_hash == "7208df90b0cbff595d239c0db5ce485f85f96f79a3f430f7d1066fafe0522ac2"
    assert definition_hash(compile_select(legacy)) == "27fe80026b359f0c8821cb6c4fb80fb7c47a5e231984fd6c74625db195f2d7ef"


def test_calendar_after_join_before_where_and_add_columns(spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    document = {
        "tables": [
            {"name": "calendar_sales", "alias": "s", "fields": [["id", "id"], ["amount", "amount"]]},
            {"name": "calendar_days", "alias": "d", "fields": [["id", "sale_id"], ["day", "day", ["cast:date"]]]},
        ],
        "join": [{"table_from": ["s", "id"], "table_to": ["d", "sale_id"], "type": "left"}],
        "calendar_period": [{"column": "day", "calendar": "fiscal_nordis", "grain": "month", "target": "period"}],
        "where": ["period:equals:2026-02-01"],
        "add_columns": [["period", "copy"]],
        "aggregate": {"group_by": ["copy"], "measures": [["amount", "net", "sum"]]},
    }
    schema = parse_schema(yaml.safe_dump(document), base_dir=ROOT)
    parsed = parse_to_ir(schema)
    statements = {
        "calendar_sales": "SELECT * FROM VALUES (1, 50), (2, 75), (3, 99) AS s(id, amount)",
        "calendar_days": "SELECT * FROM VALUES (1, DATE '2026-01-25'), (2, DATE '2026-01-26') AS d(id, day)",
    }
    expected = [(date(2026, 2, 1), 75)]
    try:
        with duckdb.connect() as db:
            for name, query in statements.items():
                db.execute(f"CREATE VIEW {name} AS {query}")
                spark.sql(query).createOrReplaceTempView(name)
            assert db.execute(compile_select(parsed, dialect="duckdb")).fetchall() == expected
            assert spark.sql(compile_select(parsed)).collect() == expected
            df = _make_engine(SparkBackend(spark=spark, is_local=True)).process_schema(schema)
            assert df.collect() == expected
    finally:
        for name in statements:
            spark.catalog.dropTempView(name)


def test_example_29_matches_exported_revenue(spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    example = ROOT.parents[3] / "examples/29_atlas_liaison"
    document = yaml.safe_load((ROOT / PIPELINE).read_bytes())
    table = document["tables"][0]
    table["name"] = "example_29_factures"
    table["filter"] = ["statut:equals:validée"]
    table["fields"] = [["date_facture", "jour", ["cast:date"]], ["entite", "entite"],
                       ["montant_ttc", "ttc"], ["montant_taxes", "taxes"], ["avoirs", "avoirs"]]
    schema = parse_schema(yaml.safe_dump(document), base_dir=example / "export")
    parsed = parse_to_ir(schema)
    expected = [(date(2026, 1, 1), "A", 140), (date(2026, 1, 1), "B", 180), (date(2026, 2, 1), "A", 75)]
    with duckdb.connect() as db:
        db.execute((example / "project/data.sql").read_text())
        db.execute((example / "export/views/revenu_net.sql").read_text())
        assert sorted(db.execute("SELECT * FROM main.atlas_revenu_net").fetchall()) == expected
        sql = compile_select(parsed, resolve_table=lambda _: "main.fact_facturation", dialect="duckdb")
        assert sorted(db.execute(sql).fetchall()) == expected
        facts = spark.createDataFrame(db.execute("SELECT * FROM main.fact_facturation").fetchall(),
                                      "facture_id string, entite string, statut string, date_facture date, "
                                      "montant_ttc decimal(12,2), montant_taxes decimal(12,2), avoirs decimal(12,2)")
        facts.createOrReplaceTempView(table["name"])
        try:
            df = _make_engine(SparkBackend(spark=spark, is_local=True)).process_schema(schema)
            assert sorted(df.collect()) == expected
            assert sorted(spark.sql(compile_select(parsed)).collect()) == expected
        finally:
            spark.catalog.dropTempView(table["name"])


def test_calendar_version_changes_parent_definition(tmp_path):
    root = tmp_path / "pipeline"
    copytree(ROOT, root)
    parent = yaml.safe_load((root / "revenu-net.yaml").read_bytes())
    parent["partials"] = [{"alias": "nested", "path": PIPELINE}]
    before = parse_to_ir(parse_schema(yaml.safe_dump(parent), base_dir=root))
    calendar = yaml.safe_load((root / CALENDAR).read_bytes())
    calendar["version"] = "2026.2"
    (root / CALENDAR).write_text(yaml.safe_dump(calendar))
    after = parse_to_ir(parse_schema(yaml.safe_dump(parent), base_dir=root))
    assert canonicalize_contract(before).definition_hash != canonicalize_contract(after).definition_hash


def test_civil_boundaries(spark):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    grains = ("day", "week", "month", "quarter", "year")
    rows = [
        ("2023-12-31", "2023-12-25", "2023-12-01", "2023-10-01", "2023-01-01"),
        ("2024-01-01", "2024-01-01", "2024-01-01", "2024-01-01", "2024-01-01"),
        ("2024-02-29", "2024-02-26", "2024-02-01", "2024-01-01", "2024-01-01"),
        ("2021-01-01", "2020-12-28", "2021-01-01", "2021-01-01", "2021-01-01"),
    ]
    expected = [tuple(map(date.fromisoformat, row)) for row in rows] + [(None,) * 5]
    document = {
        "tables": [{"name": "civil_days", "alias": "s", "fields": [["d", "d", ["cast:date"]]]}],
        "calendar_period": [dict(column="d", calendar="civil", grain=g, target=g) for g in grains],
        "select_final": [[g, g] for g in grains],
    }
    schema = parse_schema(yaml.safe_dump(document))
    parsed = parse_to_ir(schema)
    sql = {target: compile_select(parsed, dialect=target) for target in ("databricks", "duckdb", "fabric", "snowflake")}
    for target, query in sql.items():
        assert sqlglot.parse_one(query, read=target).named_selects == list(grains)
    assert "DATETRUNC(ISO_WEEK," in sql["fabric"]
    assert "DATE_TRUNC('WEEK_ISO'," in sql["snowflake"]

    inputs = [(row[0],) for row in expected]
    with duckdb.connect() as db:
        db.execute("CREATE TABLE civil_days(d DATE)")
        db.executemany("INSERT INTO civil_days VALUES (?)", inputs)
        assert sorted(db.execute(sql["duckdb"]).fetchall(), key=str) == sorted(expected, key=str)
    spark.createDataFrame(inputs, "d date").createOrReplaceTempView("civil_days")
    try:
        df = _make_engine(SparkBackend(spark=spark, is_local=True)).process_schema(schema)
        for result in (df, spark.sql(sql["databricks"])):
            assert sorted(map(tuple, result.collect()), key=str) == sorted(expected, key=str)
    finally:
        spark.catalog.dropTempView("civil_days")


def test_civil_definition_and_refusals(tmp_path):
    doc = yaml.safe_load((ROOT / "taux-de-service.yaml").read_bytes())

    def parsed():
        return parse_to_ir(parse_schema(yaml.safe_dump(doc), base_dir=tmp_path))

    binding, = doc["calendar_period"]
    month = parsed()
    assert month.calendar_definitions() == [binding]
    binding["grain"] = "year"
    assert canonicalize_contract(month).definition_hash != canonicalize_contract(parsed()).definition_hash
    binding["grain"] = "hour"
    with pytest.raises(ValueError, match="grain"):
        parsed()
    binding["grain"] = "month"
    doc["tables"][0]["fields"][0][2] = ["cast:timestamp"]
    with pytest.raises(ValueError, match="proven DATE"):
        parsed()
    (tmp_path / "calendars").mkdir()
    (tmp_path / "calendars/civil.yaml").write_bytes(b"\xff")
    with pytest.raises(ValueError, match="civil is built in"):
        parsed()


@pytest.mark.parametrize("calendar", ["civil", "fiscal_nordis"])
def test_calendar_dataframe_checks_source_before_cast(spark, calendar):
    from skifer.core.spark_backend import SparkBackend
    from tests.test_sql_compiler import _make_engine

    document = {
        "tables": [{"name": "calendar_input", "alias": "c", "fields": [["raw_day", "d", ["cast:date"]]]}],
        "calendar_period": [{"column": "d", "calendar": calendar, "grain": "month", "target": "period"}],
    }
    schema = parse_schema(yaml.safe_dump(document), base_dir=ROOT)
    engine = _make_engine(SparkBackend(spark=spark, is_local=True))
    for dtype in ("timestamp", "string"):
        source = spark.createDataFrame([], "raw_day " + dtype)
        with pytest.raises(ValueError, match="calendar_period requires DATE"):
            engine.process_schema(schema, dataframes_in={"calendar_input": source})


def test_calendar_connector_checks_schema_on_execute_and_publish():
    from skifer_duckdb import DuckDBConnector

    doc = {
        "tables": [{"name": "days", "fields": [["raw_day", "day", ["cast:date"]]]}],
        "calendar_period": [{"column": "day", "calendar": "civil", "grain": "week", "target": "week"}],
    }
    schema = parse_to_ir(parse_schema(yaml.safe_dump(doc)))
    with DuckDBConnector() as connector:
        connector.execute_sql("CREATE TABLE days(raw_day VARCHAR)")
        with pytest.raises(ValueError, match="calendar_period requires DATE"):
            connector.execute_schema(schema)
        with pytest.raises(ValueError, match="calendar_period requires DATE"):
            connector.publish_schema(schema, "main.weeks", "overwrite")
        assert not connector.table_exists("main.weeks")
