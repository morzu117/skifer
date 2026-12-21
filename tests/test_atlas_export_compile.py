from datetime import date
from importlib.metadata import version

import duckdb
import pytest

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import load_schema
from skifer.core.sql_compiler import compile_select
from skifer.semantic import compile_export
from skifer.semantic.resolver import SemanticQueryError
from tests.test_atlas_export_contract import (
    FIXTURE, _copy_fixture, _load, _manifest, _mutate_file, _sha256, _write_yaml,
)

SUITE = FIXTURE / "kpi_suite"
KPIS = ("revenu-net", "marge-brute", "panier-moyen", "taux-de-service")


@pytest.fixture
def suite_export(tmp_path):
    """Package the four 51.12 D pipelines and models as one checked export."""
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    template, = manifest["models"]
    manifest.update(build={"path": "pipeline"}, models=[])
    manifest["artifacts"] = [a for a in manifest["artifacts"] if a["role"] == "calendar"]
    manifest["provenance"]["definitions"] = []
    for kpi in KPIS:
        key = kpi.replace("-", "_")
        model_path = f"models/{key}.yaml"
        pipeline_path = f"{kpi}.yaml"
        definition_path = f"kpi/{kpi}.yaml"
        model, = _load(SUITE / model_path)["models"]
        bridge = _load(SUITE / pipeline_path)
        grain = bridge["contract"]["grain"]
        bridge["contract"]["completeness"] = dict(entity_column="entite", expected_entities=["A", "B"],
                                                   period_column=grain[0])
        model["metadata"] = {"delivered_by": "atlas-export/v1", "atlas_manifest": "../export.yaml"}
        metrics, measures, derived = [], [], []
        for metric in model["metrics"]:
            name = metric["name"]
            declaration = dict(name=name, unit="quantity", multi_entity="union_rows")
            if metric["type"] == "derived":
                declaration["expr"] = metric["expr"]
                derived.append(dict(name=name, expr=metric["expr"]))
            else:
                declaration["additivity"] = metric.setdefault("additivity", "additive")
                measures.append([metric["sql"], name, metric["type"]])
            metrics.append(declaration)
        entry = {**template, "key": key, "kpi": kpi, "metrics": metrics, "model": model_path,
                 "pipeline": pipeline_path, "relation": model["table"], "time_dimension": grain[0]}
        del entry["view"]
        manifest["models"].append(entry)
        nodes = [dict(id="period", type="temporal", grain="month"),
                 dict(id="aggregate", type="aggregate", group_by=grain, measures=measures)]
        if derived:
            nodes.append(dict(id="derived", type="metric_op", order="aggregate_first",
                              inputs=["aggregate"], metrics=derived))
        product = dict(id=kpi, version=bridge["data_product"]["version"])
        definition = dict(data_product=product, semantics=dict(calendar=dict(key="fiscal_nordis", version="2026.1")),
                          graph=dict(nodes=nodes, output=nodes[-1]["id"]))
        if kpi == "taux-de-service":
            entry["calendar"] = "civil"
            definition["semantics"]["calendar"] = {"key": "civil"}
            nodes[0].update(operation="period", column="jour", target="mois")
        for role, path, document in [("pipeline", pipeline_path, bridge), ("definition", definition_path, definition),
                                     ("semantic_model", model_path, {"models": [model]})]:
            _write_yaml(root / path, document)
            manifest["artifacts"].append(dict(role=role, path=path, sha256=_sha256(root / path)))
        manifest["provenance"]["definitions"].append(dict(kpi=kpi, path=definition_path, version=product["version"],
                                                          sha256=_sha256(root / definition_path)))
    _write_yaml(root / "export.yaml", manifest)
    return root


def test_kpi_suite_executes_checks_and_values(suite_export):
    result = compile_export(suite_export, "duckdb")
    assert (result.target, result.construction) == ("duckdb", "pipeline")
    assert (result.skifer_version, result.sqlglot_version) == (version("skifer"), version("sqlglot"))
    with duckdb.connect() as db:
        db.execute((SUITE / "data.sql").read_text())
        for table in ("commandes", "couts"):
            sql = compile_select(parse_to_ir(load_schema(SUITE / f"{table}.yaml")), dialect="duckdb")
            db.execute(f"CREATE TABLE {table} AS {sql}")
        expected = [
            ("P01", "A", 140), ("P01", "A", 140, 50, 90), ("P01", "A", 140, 2, 70),
            (date(2026, 1, 1), "A", 1, 2, 0.5),
        ]
        for model, row in zip(result.models, expected, strict=True):
            assert model.view_sql is None
            assert bool(model.join_checks) == (model.model_key != "taux_de_service")
            assert all(db.execute(q).fetchall() == [(0,)] for q in model.join_checks)
            assert row in db.execute(model.kpi_sql).fetchall()
            if model.model_key == "revenu_net":
                db.execute("CREATE TABLE revenu_net AS " + model.bridge_sql)
        db.execute("INSERT INTO commandes SELECT * FROM commandes WHERE entite = 'B'")
        basket = result.models[2]
        assert [db.execute(q).fetchall() for q in basket.join_checks] == [[(0,)], [(1,)]]


@pytest.mark.parametrize("target", ["fabric", "databricks"])
def test_four_kpis_render_only(suite_export, target):
    import sqlglot

    result = compile_export(suite_export, target)
    assert [k.model_key for k in result.models] == [k.replace("-", "_") for k in KPIS]
    for kpi in result.models:
        tree = sqlglot.parse_one(kpi.kpi_sql, read=target)
        assert kpi.model_key in tree.named_selects
        assert tree.args["group"]
        assert isinstance(tree.args["from_"].this, sqlglot.exp.Subquery)


def test_view_bytes_and_dialect():
    result = compile_export(FIXTURE, "duckdb")
    assert result.construction == "view"
    assert result.models[0].view_sql.encode() == (FIXTURE / "views/revenu_net.sql").read_bytes()
    with pytest.raises(ValueError, match="Delivered view requires 'duckdb'"):
        compile_export(FIXTURE, "fabric")
    with pytest.raises(ValueError, match="Unknown Atlas compilation target"):
        compile_export(FIXTURE, "bigquery")


def test_invalid_before_compilation(suite_export, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Compilation before successful validation")

    monkeypatch.setattr("skifer.core.sql_compiler.compile_select", forbidden)
    monkeypatch.setattr("skifer.core.sql_compiler.compile_join_checks", forbidden)
    monkeypatch.setattr("skifer.semantic.resolver.QueryResolver.resolve", forbidden)
    with (suite_export / "marge-brute.yaml").open("a") as file:
        file.write("\n")
    with pytest.raises(ValueError, match="R1: artifact hash mismatch: marge-brute.yaml"):
        compile_export(suite_export, "duckdb")


def test_refused_target_capability(suite_export):
    manifest = _load(suite_export / "export.yaml")
    _mutate_file(suite_export, manifest, "revenu-net.yaml",
                 lambda d: d["add_columns"][0][2].__setitem__(0, "calc:ttc / taxes"))
    _write_yaml(suite_export / "export.yaml", manifest)
    with pytest.raises(ValueError, match="refused for 'fabric'.*calc:division"):
        compile_export(suite_export, "fabric")


def test_nonservable_component_refused(suite_export):
    manifest = _load(suite_export / "export.yaml")
    _mutate_file(suite_export, manifest, "models/panier_moyen.yaml",
                 lambda d: d["models"][0]["entities"][0]["key"].append("commande"))
    _write_yaml(suite_export / "export.yaml", manifest)
    with pytest.raises(SemanticQueryError, match="nb_commandes.*grain.*commande"):
        compile_export(suite_export, "duckdb")


@pytest.mark.parametrize("semantic_sql", [
    "SELECT SUM(x) AS x FROM _atlas_bridge AS t0",
    "SELECT SUM(a.x) AS x FROM _atlas_bridge AS a JOIN _atlas_bridge AS b ON a.k = b.k",
    "SELECT SUM(x) AS x FROM _atlas_bridge WHERE k IN (SELECT k FROM _atlas_bridge)",
])
def test_bridge_binding_refuses_what_a_positional_splice_cannot_bind(semantic_sql):
    from skifer.semantic.atlas_export import _over_bridge

    with pytest.raises(ValueError, match="unaliased reference"):
        _over_bridge(semantic_sql, "SELECT k, x FROM main.source", "duckdb")


@pytest.mark.parametrize("target", ["duckdb", "databricks", "fabric"])
def test_bridge_binding_leaves_no_unbound_model_reference(target):
    from skifer.semantic.atlas_export import _over_bridge

    bound = _over_bridge("SELECT k, SUM(x) AS x FROM _atlas_bridge GROUP BY k",
                         "WITH c AS (SELECT 1 AS k) SELECT k, 2 AS x FROM c", target)
    assert bound.startswith("WITH c AS")
    assert "FROM (SELECT k, 2 AS x FROM c) AS _atlas_bridge" in bound


def test_unversioned_civil_export_without_calendar_artifacts(suite_export):
    from skifer.semantic.atlas_export import check_export

    manifest = _load(suite_export / "export.yaml")
    manifest["models"] = [manifest["models"][-1]]
    manifest["provenance"]["definitions"] = [manifest["provenance"]["definitions"][-1]]
    manifest["calendars"] = []
    manifest["artifacts"] = [a for a in manifest["artifacts"] if "taux" in a["path"]]
    for entity in manifest["scope"]["expected_entities"]:
        entity["calendar"] = "civil"
    _write_yaml(suite_export / "export.yaml", manifest)
    assert compile_export(suite_export, "duckdb").models[0].model_key == "taux_de_service"

    definition = manifest["provenance"]["definitions"][0]["path"]
    _mutate_file(suite_export, manifest, definition, lambda d: d["semantics"]["calendar"].update(version="1"))
    assert [rule for rule, _ in check_export(suite_export, manifest)] == ["R3"]


def test_pipeline_named_calendar_version_mismatch(suite_export):
    from skifer.semantic.atlas_export import check_export

    manifest = _load(suite_export / "export.yaml")
    _mutate_file(suite_export, manifest, "kpi/revenu-net.yaml",
                 lambda d: d["semantics"]["calendar"].update(version="incorrect"))
    assert [rule for rule, _ in check_export(suite_export, manifest)] == ["R3"]
