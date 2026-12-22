from copy import deepcopy
from pathlib import Path

import pytest
import yaml

from skifer.semantic.derived import definitions
from skifer.semantic.evidence import build_metric_evidence
from skifer.semantic.metric_views import metric_view_definition, MetricViewTranslationError
from skifer.semantic.planner import SemanticPlanner
from skifer.semantic.resolver import QueryResolver, SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from skifer.semantic.validator import SemanticValidator


def model():
    m = yaml.safe_load((Path(__file__).parent / "fixtures/atlas/models/revenu_net.yaml").read_text())["models"][0]
    del m["metadata"]
    m["metrics"].append({"name": "ratio", "type": "derived", "expr": "revenu_net / NULLIF(revenu_net + 2, 0)"})
    return m


@pytest.mark.parametrize("expr, error", [
    ("missing + 1", "unknown"), ("ratio + 1", "cycle"), ("x.col", "token"),
    ("SUM(revenu_net)", "unknown"), ("NULLIF(revenu_net, 1)", "zero"),
    ("COALESCE(revenu_net, revenu_net)", "literal"), ("1; SELECT 1", "token"),
])
def test_closed_expression(expr, error):
    m = model()
    m["metrics"][-1]["expr"] = expr
    assert any(error in msg for msg in SemanticValidator().validate(m).errors)


def test_depth_and_cycles():
    metrics = [dict(name="base", type="sum", sql="a")]
    for i in range(5):
        metrics.append(dict(name=f"d{i}", type="derived", expr=metrics[-1]["name"]))
    assert len(definitions(metrics[:-1])) == 4
    with pytest.raises(ValueError, match="depth exceeds 4"):
        definitions(metrics)
    metrics[1]["expr"] = "d1"
    with pytest.raises(ValueError, match="cycle"):
        definitions(metrics)


def test_component_checks_and_evidence(tmp_path):
    from skifer_duckdb import DuckDBConnector
    m = model()
    m["key"] = m["name"] = "sales"
    (tmp_path / "semantic_catalog.yaml").write_text(yaml.safe_dump({"models": [{
        "key": "sales", "file": "sales.yaml", "metrics": ["revenu_net", "ratio"],
        "dimensions": ["mois_fiscal", "entite"]}]}))
    def engine(connector, schema):
        (tmp_path / "sales.yaml").write_text(yaml.safe_dump({"models": [schema]}))
        return SemanticEngine.from_backend(connector, models_dir=str(tmp_path))
    def evidence(connector, schema):
        e = engine(connector, schema)
        resolver = QueryResolver(SemanticPlanner(e), dialect="duckdb")
        query = SemanticQuery("sales", metrics=["ratio"])
        compiled = resolver.resolve(query, e._get_model("sales"), None)
        assert schema["metrics"][0]["type"].upper() + "(" in compiled.full_sql
        return build_metric_evidence(compiled.selected_expressions, {})[0].definition_hash

    with DuckDBConnector() as c:
        before = evidence(c, m)
        changed = deepcopy(m)
        changed["metrics"][0]["type"] = "avg"
        assert evidence(c, changed) != before
        m["metrics"][0].update(additivity="semi_additive", non_additive_dimensions=["entite"])
        with pytest.raises(SemanticQueryError, match="semi_additive"):
            evidence(c, m)
        m["metrics"][-1]["expr"] = "missing"
        with pytest.raises(ValueError, match="unknown derived metric component"):
            engine(c, m)._get_model("sales")
    with pytest.raises(MetricViewTranslationError, match="derived"):
        metric_view_definition(model(), "demo")


def test_atlas_derived_respects_component_union_rows_before_sql(tmp_path):
    from skifer_duckdb import DuckDBConnector
    from tests.test_atlas_export_contract import _copy_fixture, _derived_export, _manifest, _write_yaml
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _derived_export(root, manifest)
    # Even a more permissive declaration for the derived metric cannot relax its component.
    manifest["models"][0]["metrics"][-1]["multi_entity"] = "combine_results"
    _write_yaml(root / "export.yaml", manifest)
    catalog = yaml.safe_load((root / "models/semantic_catalog.yaml").read_text())
    catalog["models"][0]["metrics"].append("double_revenu")
    _write_yaml(root / "models/semantic_catalog.yaml", catalog)
    with DuckDBConnector() as c:
        engine = SemanticEngine.from_backend(c, models_dir=str(root / "models"))
        with pytest.raises(SemanticQueryError, match="revenu_net.*union_rows"):
            engine.query(SemanticQuery("revenu_net", metrics=["double_revenu"]))


def test_derived_lineage_follows_only_aggregated_components():
    from skifer.lineage.tracker import LineageTracker

    m = model()
    m["metrics"].append({"name": "unselected", "type": "sum", "sql": "another_column"})
    edges = LineageTracker.selected_subgraph(m, {"ratio"}).edges
    assert [(e.source_column, e.target_column) for e in edges] == [("revenu_net", "ratio")]


def test_constant_expression_returns_one_aggregate_row(tmp_path):
    from skifer_duckdb import DuckDBConnector
    m = model()
    m["table"] = "main.inputs"
    m["metrics"][-1]["expr"] = "(4 - 1) * 2"
    (tmp_path / "model.yaml").write_text(yaml.safe_dump({"models": [m]}))
    (tmp_path / "semantic_catalog.yaml").write_text(yaml.safe_dump({"models": [{
        "key": m["key"], "file": "model.yaml", "metrics": ["ratio"], "dimensions": ["entite"]}]}))
    with DuckDBConnector() as c:
        c.execute_sql("CREATE TABLE inputs AS SELECT * FROM (VALUES (1), (2)) t(revenu_net)")
        engine = SemanticEngine.from_backend(c, models_dir=str(tmp_path))
        assert engine.query(SemanticQuery(m["key"], metrics=["ratio"])).fetchall() == [(6,)]


def test_unary_sign_and_numeric_fallback_are_closed_tokens():
    from skifer.semantic.derived import Parser
    expr = Parser("-x + COALESCE(y, +2.5)").parse()
    assert expr.render({"x": "SUM(a)", "y": "MAX(b)"}.__getitem__) == "((-SUM(a)) + COALESCE(MAX(b), 2.5))"


def test_integer_components_produce_fractional_ratio():
    from unittest.mock import patch
    from skifer_duckdb import DuckDBConnector

    models = Path(__file__).parent / "fixtures/atlas/kpi_suite/models"
    with DuckDBConnector() as connector:
        connector.execute_sql("CREATE TABLE taux_de_service AS SELECT 1 AS lignes_ok, 2 AS lignes")
        engine = SemanticEngine.from_backend(connector, models_dir=str(models))
        planner = SemanticPlanner(engine)
        query = SemanticQuery("taux_de_service", metrics=["taux_de_service"])
        model = engine._get_model(query.model_name)
        with patch.object(planner, "_check_fanout", wraps=planner._check_fanout) as fanout:
            sql = QueryResolver(planner, dialect="duckdb").resolve(query, model, None).full_sql
        assert [ref.name for ref in fanout.call_args.args[0]] == ["taux_de_service", "lignes_ok", "lignes"]
        assert connector.execute_sql(sql).fetchall() == [(0.5,)]
        fabric = QueryResolver(planner, dialect="fabric").resolve(query, model, None).full_sql
        assert "CAST(SUM([lignes_ok]) AS FLOAT)" in fabric
