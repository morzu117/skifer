"""Runtime checks over copies of the export, including the contract checker's mutations."""

from copy import deepcopy
from decimal import Decimal
import subprocess
import sys

import pytest

from skifer.semantic.resolver import SemanticQuery, SemanticQueryError
from skifer.semantic.semantic import SemanticEngine
from tests.test_atlas_contract import atlas_runtime  # noqa: F401
from tests.test_atlas_export_contract import (
    MUTATIONS, _copy_fixture, _load, _manifest, _write_yaml,
)


@pytest.fixture
def export(tmp_path, atlas_runtime):
    _, backend = atlas_runtime
    root = _copy_fixture(tmp_path)
    engine = SemanticEngine.from_backend(backend, models_dir=str(root / "models"), dialect="duckdb")
    return root, engine, backend


def _assert_refused(export, message):
    root, engine, backend = export
    with pytest.raises(ValueError, match=message) as error:
        engine.query(SemanticQuery("revenu_net", metrics=["revenu_net"], group_by=["entite"]))
    assert "revenu_net" in str(error.value)
    assert str(root) not in str(error.value)
    assert "revenu_net" not in engine._cache
    assert backend.sql == []


@pytest.mark.parametrize(("rule", "mutate"), [item for item in MUTATIONS if item.values[0] in ("R9", "R10")])
def test_engine_rejects_contract_mutations(export, rule, mutate):
    root, _, _ = export
    manifest = _manifest()
    mutate(root, manifest)
    _write_yaml(root / "export.yaml", manifest)
    _assert_refused(export, rf"{rule} .*: revenu_net;")


@pytest.mark.parametrize("link", [None, 42, "", "/private/absolute.yaml", "a\\b", "C:export", "missing.yaml"])
def test_bad_manifest_link_has_no_effect(export, link):
    root, _, _ = export
    path = root / "models/revenu_net.yaml"
    document = _load(path)
    metadata = document["models"][0]["metadata"]
    if link is None:
        del metadata["atlas_manifest"]
    else:
        metadata["atlas_manifest"] = link
    _write_yaml(path, document)
    _assert_refused(export, "R8")


@pytest.mark.parametrize("content", [b"models: [\n", b"\xff", b"[]", b"{}", b"format: wrong"])
def test_unreadable_manifest_has_no_effect(export, content):
    root, _, _ = export
    (root / "export.yaml").write_bytes(content)
    _assert_refused(export, "R8")


@pytest.mark.parametrize(("path", "new"), [
    (("format",), "atlas-export/v2"), (("other",), 1), (("scope",), None),
    (("scope", "expected_entities"), []), (("scope", "entity_dimension"), []),
    (("scope", "expected_entities", 0), []), (("scope", "expected_entities", 0, "currency"), "eur"),
    (("scope", "expected_entities", 0, "calendar"), 1), (("scope", "expected_entities", 0, "id"), 1),
    (("scope", "other"), 0), (("scope", "expected_entities", 0, "other"), 0),
    (("models",), []), (("models", 0, "key"), "other"), (("models", 0, "model"), "models/other.yaml"),
    (("models", 0, "model"), "../outside"), (("models", 0, "model"), "/private/absolute.yaml"),
    (("models", 0, "unknown"), {}), (("models", 0, "metrics"), {}),
    (("models", 0, "metrics", 0, "name"), 1), (("models", 0, "metrics", 0, "unit"), "unknown"),
    (("models", 0, "metrics", 0, "currency"), None), (("models", 0, "metrics", 0, "additivity"), {}),
    (("models", 0, "metrics", 0, "multi_entity"), "unknown"), (("models", 0, "metrics", 0, "other"), True),
    (("models", 0, "metrics", 0, "non_additive_dimensions"), ["entite"]),
    (("models", 0, "metrics", 0, "currency_conversion"), None),
    (("models", 0, "metrics", 0, "currency_conversion"), {"to": "EUR"}),
    (("models", 0, "metrics", 0, "last_value"), "latest"),
    (("models", 0, "metrics", 0, "last_value"), {"relation": "r", "order_by": "d", "as_of": "today"}),
    (("models", 0, "metrics", 0, "last_value"), {"relation": "r", "order_by": "d"}),
])
def test_unexpected_shape_or_wrong_model_identity_has_no_effect(export, path, new):
    root, _, _ = export
    manifest = _manifest()
    parent = manifest
    for part in path[:-1]:
        parent = parent[part]
    parent[path[-1]] = new
    _write_yaml(root / "export.yaml", manifest)
    _assert_refused(export, "R8")


@pytest.mark.parametrize("change", ["semantic-only", "manifest-only", "additivity", "dimensions", "model-key"])
def test_model_and_manifest_must_agree_in_both_directions(export, change):
    root, _, _ = export
    path = root / "models/revenu_net.yaml"
    document = _load(path)
    model = document["models"][0]
    manifest = _manifest()
    declared = manifest["models"][0]["metrics"]
    if change == "semantic-only":
        model["metrics"].append({**model["metrics"][0], "name": "another"})
    elif change == "manifest-only":
        declared.append({**declared[0], "name": "another"})
    elif change == "additivity":
        model["metrics"][0]["additivity"] = "non_additive"
    elif change == "dimensions":
        declared[0].update(additivity="semi_additive", non_additive_dimensions=["mois_fiscal"])
        model["metrics"][0].update(additivity="semi_additive", non_additive_dimensions=["entite"])
    else:
        model["key"] = "other"
    _write_yaml(path, document)
    _write_yaml(root / "export.yaml", manifest)
    _assert_refused(export, "R8: .*" + ("another" if change.endswith("-only") else "revenu_net"))


@pytest.mark.parametrize(("currency", "to", "accepted"), [
    ("SEK", None, False), ("EUR", "USD", False), ("SEK", "SEK", True),
])
def test_currency_must_match_entities_or_conversion_target(export, currency, to, accepted):
    root, engine, _ = export
    manifest = _manifest()
    metric = manifest["models"][0]["metrics"][0]
    metric.update(currency=currency, multi_entity="combine_results")
    if to:
        metric["currency_conversion"] = {"to": to, "rate_relation": "rates", "rate_date": "period_end"}
    _write_yaml(root / "export.yaml", manifest)
    if accepted:
        assert engine.query(SemanticQuery("revenu_net", metrics=["revenu_net"])) == [(Decimal("395.00"),)]
    else:
        _assert_refused(export, "R10 currency mismatch: revenu_net")


def test_entity_dimension_must_exist_on_owner(export):
    root, engine, backend = export
    manifest = _manifest()
    manifest["scope"]["entity_dimension"] = "other"
    _write_yaml(root / "export.yaml", manifest)
    with pytest.raises(SemanticQueryError, match="expose entity dimension 'other'"):
        engine.query(SemanticQuery("revenu_net", metrics=["revenu_net"]))
    assert backend.sql == []


def test_manifest_shared_by_resolved_path_and_invalidated_on_reload(export):
    root, engine, backend = export
    model = _load(root / "models/revenu_net.yaml")
    model["models"][0].update(key="second")
    model["models"][0]["metadata"]["atlas_manifest"] = "../models/../export.yaml"
    _write_yaml(root / "models/second.yaml", model)
    catalog = _load(root / "models/semantic_catalog.yaml")
    catalog["models"].append({**catalog["models"][0], "key": "second", "file": "second.yaml"})
    _write_yaml(root / "models/semantic_catalog.yaml", catalog)
    manifest = _manifest()
    entry = deepcopy(manifest["models"][0])
    entry.update(key="second", model="models/second.yaml")
    manifest["models"].append(entry)
    _write_yaml(root / "export.yaml", manifest)
    engine.reload_catalog()
    assert engine._atlas_manifests == {}
    assert engine._atlas_model_entry("entites") is None
    assert engine._atlas_manifests == {}
    _, scope = engine._atlas_model_entry("revenu_net")
    (root / "export.yaml").unlink()
    second, same_scope = engine._atlas_model_entry("second")
    assert second.key == "second" and same_scope is scope
    engine.reload_catalog()
    _assert_refused(export, "R8")
    _write_yaml(root / "export.yaml", manifest)
    assert engine._atlas_model_entry("second")[0] == second
    assert backend.sql == []


def test_cached_manifest_objects_are_frozen(export):
    # The cache shares one scope between models: a mutation must be impossible, not just avoided.
    from dataclasses import FrozenInstanceError

    _, engine, _ = export
    entry, scope = engine._atlas_model_entry("revenu_net")
    with pytest.raises(FrozenInstanceError):
        scope.entity_dimension = "other"
    with pytest.raises(FrozenInstanceError):
        entry.metrics[0].multi_entity = "combine_results"
    assert isinstance(scope.expected_entities, tuple) and isinstance(entry.metrics, tuple)


def test_manifest_import_is_spark_free():
    subprocess.run([sys.executable, "-c", """
import sys
import skifer.semantic.atlas_manifest
assert not {'jsonschema', 'pyspark', 'mlflow', 'skifer.agentic'}.intersection(sys.modules)
"""], check=True)


def test_time_only_semi_additivity_can_combine_entities(export):
    from tests.test_atlas_export_contract import _r9_semantics

    root, engine, _ = export
    manifest = _manifest()
    _r9_semantics(root, manifest, "semi_additive", ["mois_fiscal"])
    _write_yaml(root / "export.yaml", manifest)
    rows = engine.query(SemanticQuery("revenu_net", metrics=["revenu_net"], group_by=["mois_fiscal"]))
    assert sorted((month.isoformat(), amount) for month, amount in rows) == [
        ("2026-01-01", Decimal("320.00")), ("2026-02-01", Decimal("75.00")),
    ]


def test_additivity_refusal_precedes_union_rows(export):
    from tests.test_atlas_export_contract import _r9_semantics

    root, engine, backend = export
    manifest = _manifest()
    _r9_semantics(root, manifest, "non_additive")
    manifest["models"][0]["metrics"][0]["multi_entity"] = "union_rows"
    _write_yaml(root / "export.yaml", manifest)
    with pytest.raises(SemanticQueryError, match="non_additive: re-aggregating it above the declared grain"):
        engine.query(SemanticQuery("revenu_net", metrics=["revenu_net"]))
    assert backend.sql == []
