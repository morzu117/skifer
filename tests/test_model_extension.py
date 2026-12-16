"""Plan 51.6 C. Project joins over an otherwise immutable Atlas delivery."""
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from skifer.adaptive.models import usage_event_from_evidence
from skifer.cli import run_semantic_schema_validate
from skifer.observability.certification_store import SqliteCertificationStore
from skifer.semantic.access_policy import SemanticAccessDenied
from skifer.semantic.atlas_export import check_export
from skifer.semantic.domain_graph import DomainGraph
from skifer.semantic.resolver import QueryResolver, SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from tests.test_atlas_completeness import CLOSE, JAN, counts, promoted
from tests.test_atlas_contract import atlas_runtime  # noqa: F401
from tests.test_atlas_export_contract import (
    _copy_fixture, _load, _refresh_artifact, _r8_divergent, _r9_entity_dimension,
    _r10_currency, _write_yaml,
)


MODEL = "revenu_net"
QUERY = SemanticQuery(MODEL, metrics=[MODEL], group_by=["entite", "entites.segment"])
ROWS = [("A", "Nord", Decimal("215.00")), ("B", "Sud", Decimal("180.00"))]


@pytest.fixture
def delivery(tmp_path):
    root = _copy_fixture(tmp_path)
    path = root / "models/revenu_net.yaml"
    doc = _load(path)
    model = doc["models"][0]
    extension = {"extends": MODEL, "entities": [model["entities"].pop()],
                 "relationships": model.pop("relationships")}
    model["metadata"]["source_definition_hash"] = "fixed-pipeline-hash"
    _write_yaml(path, doc)
    manifest = _load(root / "export.yaml")
    _refresh_artifact(manifest, root, "models/revenu_net.yaml")
    _write_yaml(root / "export.yaml", manifest)
    return path, path.with_suffix(".extend.yaml"), extension


def engine_for(model, backend, **kwargs):
    return SemanticEngine.from_backend(backend, models_dir=str(model.parent), dialect="duckdb", **kwargs)


def test_extension_lazily_adds_join_and_invalidates_model_and_graph(delivery, atlas_runtime):
    model, path, extension = delivery
    _, backend = atlas_runtime
    delivered = model.read_bytes()
    root = model.parents[1]
    manifest = _load(root / "export.yaml")
    _write_yaml(path, extension)
    with patch.object(Path, "read_bytes", side_effect=AssertionError("eager extension read")):
        engine = engine_for(model, backend)
        engine.list_models()
        assert engine._cache == {}
    path.unlink()
    graph = DomainGraph(engine)
    assert graph.neighbors(MODEL) == ()
    with pytest.raises(SemanticQueryError, match="No declared relationship"):
        engine.query(QUERY)
    assert not backend.sql

    _write_yaml(path, extension)
    cached = engine._get_model(MODEL)
    assert engine._get_model(MODEL) is cached
    assert sorted(engine.query(QUERY)) == ROWS
    assert [edge.relationship.join_type for edge in graph.neighbors(MODEL)] == ["left"]
    assert check_export(root, manifest) == []
    assert model.read_bytes() == delivered
    assert cached["metadata"] == _load(model)["models"][0]["metadata"]

    extension["relationships"][0]["join_type"] = "inner"
    _write_yaml(path, extension)
    assert engine._get_model(MODEL) is not cached
    assert [edge.relationship.join_type for edge in graph.neighbors(MODEL)] == ["inner"]
    assert sorted(engine.query(QUERY)) == ROWS
    assert "INNER JOIN" in backend.sql[-1].upper()
    path.unlink()
    assert graph.neighbors(MODEL) == ()
    assert model.read_bytes() == delivered


@pytest.mark.parametrize(("invalid", "field"), [
    ({"unexpected": 1}, "unexpected"),
    ({"extends": "other"}, "extends"),
    ({"entities": [], "relationships": []}, "entities"),
    ({"entities": [{"name": "entite", "type": "unique", "key": "entite"}]}, "type"),
    ({"entities": [{"name": "observation", "type": "foreign", "key": "entite"}]}, "observation"),
    ({"entities": [{"name": "entite", "type": "foreign", "key": ["entite", MODEL]}]}, MODEL),
    ({"relationships": [{"from_entity": "missing"}]}, "from_entity"),
    ({"relationships": [{"join_type": "cross"}]}, "join_type"),
    ({"relationships": [{"extra": True}]}, "extra"),
    ({"metadata": {}}, "metadata"),
])
def test_bad_extension_evicts_cached_model_before_sql(delivery, atlas_runtime, invalid, field):
    model, path, extension = delivery
    _, backend = atlas_runtime
    _write_yaml(path, extension)
    engine = engine_for(model, backend)
    engine._get_model(MODEL)
    if invalid.get("relationships"):
        extension["relationships"][0].update(invalid["relationships"][0])
    else:
        extension.update(invalid)
    _write_yaml(path, extension)
    with pytest.raises(ValueError) as exc:
        engine.query(QUERY)
    filename, detail = str(exc.value).split(": ", 1)
    assert filename == path.name and field in detail
    assert MODEL not in engine._cache
    assert backend.sql == []


def test_extension_cannot_repeat_delivered_relationship(delivery, atlas_runtime):
    model, path, extension = delivery
    _, backend = atlas_runtime
    document = _load(model)
    document["models"][0]["entities"].extend(extension.pop("entities"))
    document["models"][0]["relationships"] = extension["relationships"]
    _write_yaml(model, document)
    _write_yaml(path, extension)
    engine = engine_for(model, backend)
    with pytest.raises(ValueError, match=r"revenu_net.extend.yaml.*duplicate relationship name 'revenu_entites'"):
        engine.query(QUERY)
    assert MODEL not in engine._cache and not backend.sql


@pytest.mark.parametrize(("rule", "mutate"), [
    ("R8", _r8_divergent), ("R9", _r9_entity_dimension), ("R10", _r10_currency),
])
def test_extension_preserves_manifest_refusals(delivery, atlas_runtime, rule, mutate):
    model, path, extension = delivery
    _, backend = atlas_runtime
    _write_yaml(path, extension)
    root = model.parents[1]
    manifest = _load(root / "export.yaml")
    mutate(root, manifest)
    _write_yaml(root / "export.yaml", manifest)
    engine = engine_for(model, backend)
    with pytest.raises(ValueError, match=rule):
        engine.query(QUERY)
    assert MODEL not in engine._cache and not backend.sql


def test_extension_preserves_fanout_and_non_additivity_checks(delivery, atlas_runtime):
    model, path, extension = delivery
    _, backend = atlas_runtime
    extension["relationships"][0]["cardinality"] = "one_to_many"
    _write_yaml(path, extension)
    engine = engine_for(model, backend)
    with pytest.raises(SemanticQueryError, match="fanout"):
        engine.query(QUERY)

    document = _load(model)
    document["models"][0]["metrics"][0]["additivity"] = "non_additive"
    _write_yaml(model, document)
    manifest_path = model.parents[1] / "export.yaml"
    manifest = _load(manifest_path)
    manifest["models"][0]["metrics"][0]["additivity"] = "non_additive"
    _write_yaml(manifest_path, manifest)
    engine.reload_catalog()
    with pytest.raises(SemanticQueryError, match="non_additive"):
        engine.query(SemanticQuery(MODEL, metrics=[MODEL], group_by=["entite"]))
    assert backend.sql == []


def test_enforce_rechecks_join_and_keeps_table_certificate(delivery, atlas_runtime):
    model, path, extension = delivery
    _, backend = atlas_runtime
    store = SqliteCertificationStore(":memory:")
    root, joined = "main.atlas_revenu_net", "main.atlas_entites"
    promoted(store, root, CLOSE, counts(("A", JAN, 1), ("B", JAN, 1)), run_id="revenue")
    original = store.get_certification(root)
    engine = engine_for(model, backend, certification_store=store,
                        config={"environments": {"DEV": {"semantic_certification_policy": "enforce"}}})
    _write_yaml(path, extension)
    # Exercise recheck even if another request evicts the target after planning.
    resolve = QueryResolver.resolve

    def resolve_then_evict(*args, **kwargs):
        resolved = resolve(*args, **kwargs)
        engine._cache.pop("entites")
        return resolved

    with patch.object(QueryResolver, "resolve", resolve_then_evict), pytest.raises(SemanticAccessDenied, match="MISSING"):
        engine.query(QUERY)
    assert backend.sql == []

    promoted(store, joined, CLOSE, None, run_id="directory")
    for join_type in ("left", "inner"):
        extension["relationships"][0]["join_type"] = join_type
        _write_yaml(path, extension)
        result = engine.query_with_evidence(QUERY)
        assert sorted(result.dataframe) == ROWS
        assert result.evidence.policy.decision == "ALLOW"
        assert {s.dataset: (s.certification_status, s.definition_hash) for s in result.evidence.sources} == {
            table: ("CERTIFIED", store.get_certification(table).definition_hash) for table in (root, joined)
        }
        event = usage_event_from_evidence(result.evidence, environment="DEV", consumer_class="default")
        assert event.model_hashes == tuple(sorted(store.get_certification(table).definition_hash for table in (root, joined)))
    assert store.get_certification(root) == original
    store.close()


def test_cli_checks_extension_structure_local_and_remote_references(delivery, capsys):
    model, path, extension = delivery
    target = model.with_name("entites.yaml")
    _write_yaml(path, extension)
    assert run_semantic_schema_validate([str(path)]) == 0
    assert run_semantic_schema_validate([str(path), str(target), str(model)]) == 0
    extension["relationships"][0]["to_entity"] = "absent"
    _write_yaml(path, extension)
    assert run_semantic_schema_validate([str(model), str(path), str(target)]) == 1
    assert "unknown entity 'absent'" in capsys.readouterr().out
    extension["extends"] = "wrong"
    _write_yaml(path, extension)
    assert run_semantic_schema_validate([str(model), str(path)]) == 1
    assert "extends" in capsys.readouterr().out
    extension["entities"][0]["type"] = "primary"
    _write_yaml(path, extension)
    assert run_semantic_schema_validate([str(path)]) == 1
    assert "$.entities[0].type" in capsys.readouterr().out


def test_merge_never_shares_nested_objects_with_the_cached_model(tmp_path):
    from skifer.semantic.model_extension import merge_extension

    model = {
        "name": "sales", "key": "sales", "table": "main.sales",
        "dimensions": [{"name": "entite", "sql": "entite", "type": "string"}],
        "metrics": [{"name": "total", "sql": "amount", "type": "sum"}],
    }
    extension = {"extends": "sales", "entities": [{"name": "entite", "type": "foreign", "key": "entite"}]}
    snapshot = repr(model)
    merged = merge_extension(model, extension, tmp_path / "sales.extend.yaml", "sales")
    merged["dimensions"][0]["name"] = "mutated"
    merged["entities"][0]["key"] = "mutated"
    assert repr(model) == snapshot
    assert extension["entities"][0]["key"] == "entite"
