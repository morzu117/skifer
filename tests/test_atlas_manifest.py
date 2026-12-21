"""Runtime checks over copies of the export, including the contract checker's mutations."""

from contextlib import contextmanager
from copy import copy, deepcopy
from dataclasses import replace
from decimal import Decimal
import subprocess
import sys
from unittest.mock import patch

import pytest

from skifer.core.pipeline import PublicationRefused
from skifer.semantic.access_policy import ConsumerContext, SemanticAccessDenied
from skifer.semantic.planner import SemanticPlanner
from skifer.semantic.resolver import QueryResolver, SemanticQuery, SemanticQueryError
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


@pytest.mark.parametrize("with_monetary_model", [False, True], ids=["count-only", "shared-monetary-model"])
def test_missing_entity_currency_on_model_load(export, with_monetary_model):
    root, engine, _ = export
    manifest = _manifest()
    entry = manifest["models"][0]
    if with_monetary_model:
        other = deepcopy(entry)
        other.update(key="sales", model="models/sales.yaml")
        other["metrics"][0]["name"] = "sales_total"
        manifest["models"].append(other)
    metric = entry["metrics"][0]
    metric["unit"] = "count"
    del metric["currency"], manifest["scope"]["expected_entities"][1]["currency"]
    _write_yaml(root / "export.yaml", manifest)
    if with_monetary_model:
        _assert_refused(export, "R10 missing currency for entity 'B': sales_total")
    else:
        _, scope = engine._atlas_model_entry("revenu_net")
        assert [entity.currency for entity in scope.expected_entities] == ["EUR", None]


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


@pytest.mark.parametrize("invalid", [
    {"k": 0}, {"k": True}, {"k": 1.5}, {"k": "2"}, {"direction": "latest"}, {"extra": "asc"},
])
def test_invalid_last_value_rank_is_refused_before_sql(export, invalid):
    root, _, _ = export
    manifest = _manifest()
    manifest["models"][0]["metrics"][0]["last_value"] = {
        "relation": "r", "order_by": "d", "as_of": "period_end", **invalid,
    }
    _write_yaml(root / "export.yaml", manifest)
    _assert_refused(export, "R8: .*last_value")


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
    # 51.8 B: February lacks B. Its former partial sum of 75 must now be NULL.
    assert sorted((month.isoformat(), amount) for month, amount in rows) == [
        ("2026-01-01", Decimal("320.00")), ("2026-02-01", None),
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


@pytest.fixture
def combined(export):
    root, _, _ = export
    manifest = _manifest()
    manifest["models"][0]["metrics"][0]["multi_entity"] = "combine_results"
    _write_yaml(root / "export.yaml", manifest)
    return export


def _revenue(**kwargs):
    return SemanticQuery("revenu_net", metrics=["revenu_net"], **kwargs)


@pytest.mark.parametrize(("compiler", "groups", "rows"), [
    ("_build_sql", [], [(Decimal("395.00"),)]),
    # A homonymous dimension on the joined model cannot pin the metric's entity.
    ("compile_plan", ["entites.entite"], [("A", None), ("B", None)]),
])
def test_combine_guard_in_both_resolve_paths(combined, compiler, groups, rows):
    _, engine, backend = combined
    with patch.object(QueryResolver, compiler, autospec=True, side_effect=getattr(QueryResolver, compiler)) as build:
        assert sorted(engine.query(_revenue(group_by=groups))) == rows
    build.assert_called_once()
    assert 'COUNT(DISTINCT m0."entite") = 2 AND COUNT(*) = COUNT(m0."revenu_net")' in backend.sql[-1]


def test_combine_guard_kept_for_a_qualified_metric_reference(combined):
    _, engine, backend = combined
    query = SemanticQuery("revenu_net", metrics=["revenu_net.revenu_net"])
    assert engine.query(query) == [(Decimal("395.00"),)]
    assert 'COUNT(DISTINCT m0."entite") = 2 AND COUNT(*) = COUNT(m0."revenu_net")' in backend.sql[-1]


def test_combine_filter_on_joined_homonym_entity_is_not_a_pin(combined):
    # Filtering the joined model's homonymous dimension does not pin the metric's own
    # entity: the guard still expects every entity, so the partial total is NULL.
    _, engine, backend = combined
    query = _revenue(filters=[{"column": "entites.entite", "operator": "eq", "value": "A"}])
    assert engine.query(query) == [(None,)]
    assert 'COUNT(DISTINCT m0."entite") = 2' in backend.sql[-1]


def test_combine_null_amount_with_both_entities_present(combined):
    _, engine, backend = combined
    backend.connection.execute("UPDATE fact_facturation SET montant_ttc = NULL WHERE facture_id = '4'")
    assert engine.query(_revenue()) == [(None,)]


@pytest.mark.parametrize(("values", "count", "amount"), [
    (["A", "A"], 1, Decimal("215.00")),
    (["B", "A", "B"], 2, Decimal("395.00")),
])
def test_combine_counts_distinct_requested_entities(combined, values, count, amount):
    _, engine, backend = combined
    query = _revenue(filters=[{"column": "entite", "operator": "in", "value": values}])
    plan = SemanticPlanner(engine).plan(query)
    assert isinstance(plan.entity_scopes, tuple)
    scope, = plan.entity_scopes
    assert (scope.metric, scope.across_entities, scope.expected_count) == (plan.metrics[0], True, count)
    assert engine.query(query) == [(amount,)]
    assert f'COUNT(DISTINCT m0."entite") = {count} ' in backend.sql[-1]


@pytest.mark.parametrize(("filters", "message"), [
    ([{"column": "entite", "operator": "in", "value": ["A", "X"]}], "Unknown entity"),
    # Review 51.8 B: an empty selection is refused rather than compiled to an always-false predicate.
    ([{"column": "entite", "operator": "in", "value": []}], "at least one entity"),
    ([{"column": "entite", "operator": "neq", "value": "A"}], "eq or in"),
    ([{"column": "entite", "operator": "like", "value": "A%"}], "eq or in"),
    ([{"column": "entite", "operator": "is_null"}], "eq or in"),
    ([{"column": "entite", "operator": "eq", "value": "A"},
      {"column": "revenu_net.entite", "operator": "in", "value": ["A"]}], "only one entity filter"),
])
@pytest.mark.parametrize("groups", [[], ["entite"]])
def test_combine_invalid_scope_refused_before_sql(combined, filters, message, groups):
    _, engine, backend = combined
    with pytest.raises(SemanticQueryError, match=message):
        engine.query(_revenue(filters=filters, group_by=groups))
    assert backend.sql == []


@pytest.mark.parametrize(("constraints", "rows"), [
    ({"group_by": ["entite"]}, [("A", Decimal("215.00")), ("B", Decimal("180.00"))]),
    ({"filters": [{"column": "entite", "operator": "eq", "value": "B"}]}, [(Decimal("180.00"),)]),
])
def test_combine_per_entity_query_has_no_guard(combined, constraints, rows):
    _, engine, backend = combined
    assert sorted(engine.query(_revenue(**constraints))) == rows
    assert "CASE WHEN" not in backend.sql[-1]


def test_combine_counts_raw_column_and_guards_each_metric_separately(combined):
    root, engine, backend = combined
    path = root / "models/revenu_net.yaml"
    model = _load(path)
    metrics = model["models"][0]["metrics"]
    metrics[0]["filters"] = [{"sql": "entite = 'A'"}]
    metrics.append({"name": "observations", "sql": "*", "type": "count", "additivity": "additive"})
    _write_yaml(path, model)
    manifest = _load(root / "export.yaml")
    manifest["models"][0]["metrics"].append({
        "name": "observations", "unit": "count", "additivity": "additive", "multi_entity": "combine_results",
    })
    _write_yaml(root / "export.yaml", manifest)
    catalog_path = root / "models/semantic_catalog.yaml"
    catalog = _load(catalog_path)
    catalog["models"][0]["metrics"].append("observations")
    _write_yaml(catalog_path, catalog)
    engine.reload_catalog()
    query = SemanticQuery("revenu_net", metrics=["revenu_net", "observations"])
    assert engine.query(query) == [(Decimal("215.00"), 3)]
    assert 'COUNT(DISTINCT m0."entite") = 2 THEN COUNT(*) END AS observations' in backend.sql[-1]
    # The completeness check counts the raw column, never the inline-filtered expression.
    assert 'COUNT(*) = COUNT(m0."revenu_net") THEN' in backend.sql[-1]
    backend.connection.execute("UPDATE fact_facturation SET montant_ttc = NULL WHERE facture_id = '4'")
    assert engine.query(query) == [(None, 3)]


@pytest.mark.parametrize(("dialect", "guard"), [
    ("duckdb", 'COUNT(DISTINCT m0."entite") = 2 AND COUNT(*) = COUNT(m0."revenu_net")'),
    ("databricks", "COUNT(DISTINCT m0.`entite`) = 2 AND COUNT(*) = COUNT(m0.`revenu_net`)"),
    ("fabric", "COUNT_BIG(DISTINCT [m0].[entite]) = 2 AND COUNT_BIG(*) = COUNT_BIG([m0].[revenu_net])"),
])
def test_combine_guard_in_rendered_sql(combined, dialect, guard):
    _, engine, _ = combined
    resolver = QueryResolver(SemanticPlanner(engine), dialect=dialect)
    resolved = resolver.resolve(_revenue(), engine._get_model("revenu_net"), None)
    assert f"CASE WHEN {guard} THEN SUM(" in resolved.full_sql


def test_combine_view_uses_same_select_as_query(combined):
    from tests.fakes.duckdb_connector import DuckDBConnector

    root, engine, backend = combined
    query = _revenue(group_by=["mois_fiscal"])
    rows = sorted(engine.query(query))
    select_sql = backend.sql[-1]
    assert "CASE WHEN COUNT(DISTINCT" in select_sql
    connector = DuckDBConnector(connection=backend.connection)
    backend.connection.execute("CREATE SCHEMA semantic_views")
    publisher = SemanticEngine.from_backend(connector, models_dir=str(root / "models"), dialect="duckdb")
    with patch.object(connector, "create_or_replace_view", wraps=connector.create_or_replace_view) as publish:
        fqn = publisher.create_view(query, view_name="revenu_mensuel")
    publish.assert_called_once_with(fqn, select_sql)
    assert backend.connection.execute(f"SELECT * FROM {fqn} ORDER BY mois_fiscal").fetchall() == rows
    assert rows[-1][1] is None


def test_non_atlas_entity_count_keeps_exact_sql(atlas_runtime):
    engine, backend = atlas_runtime
    assert engine.query(SemanticQuery("entites", metrics=["nombre_entites"])) == [(2,)]
    assert backend.sql == ['SELECT COUNT(entite) AS nombre_entites FROM "main"."atlas_entites"']


def _group_config():
    return {"montage": "single_provider", "audiences": {
        "finance": {"entities": ["A", "B"]}, "local_a": {"entities": ["A"]},
    }}


@pytest.fixture
def group_provider(export):
    from tests.fakes.duckdb_connector import DuckDBConnector

    root, _, backend = export
    connector = DuckDBConnector(connection=backend.connection)
    backend.connection.execute("CREATE SCHEMA reports_dev")
    return root / "models", connector


def _publisher(group_provider, **env):
    models, connector = group_provider
    runtime = SemanticEngine.from_backend(
        connector, models_dir=str(models), catalog="memory",
        config={"environments": {"DEV": {"semantic_views_schema": "reports", **env}}},
    )
    runtime.core.schema_suffix = "_dev"
    return runtime


def test_semantic_engine_accepts_empty_environment(group_provider):
    models, connector = group_provider
    config = {"environments": {"local": None}}
    runtime = SemanticEngine.from_backend(
        connector, models_dir=str(models), environment="local", config=config,
    )
    assert "revenu_net" in {model["key"] for model in runtime.list_models()}
    assert runtime._env_config() == {}
    assert runtime._resolve_view_schema() == "semantic_views"
    assert config == {"environments": {"local": None}}


def test_create_view_uses_schema_from_uppercase_environment(group_provider):
    _, connector = group_provider
    runtime = _publisher(group_provider)
    fqn = runtime.create_view(_revenue(group_by=["entite"]), view_name="ventes")
    assert fqn == "memory.reports_dev.ventes"
    assert connector.table_exists(fqn)


def _publish(runtime, query, **kwargs):
    return runtime.publish_group_output(query, **{"name": "revenu", "audience": "finance", **kwargs})


@contextmanager
def _assert_single_group_write(connector):
    # The real write uses the same connection and issues its own transactional DDL.
    writer = copy(connector)
    with (
        patch.object(connector, "write_table", wraps=writer.write_table) as write,
        patch.object(connector, "create_or_replace_view") as view,
        patch.object(connector, "execute_sql_with_metadata") as execute,
        patch.object(connector, "_execute_command") as command,
    ):
        yield write
        write.assert_called_once()
        view.assert_not_called()
        execute.assert_not_called()
        command.assert_not_called()


def _assert_group_refusal(group_provider, action, error_type, message):
    from contextlib import ExitStack

    _, connector = group_provider
    inventory = "SELECT table_catalog, table_schema, table_name FROM information_schema.tables ORDER BY ALL"
    before = connector.connection.sql(inventory).fetchall()
    with ExitStack() as stack:
        spies = [
            stack.enter_context(patch.object(connector, method, wraps=getattr(connector, method)))
            for method in ("write_table", "create_or_replace_view", "execute_sql_with_metadata", "_execute_command")
            if callable(getattr(connector, method, None))
        ]
        with pytest.raises(error_type, match=message):
            action()
        for spy in spies:
            spy.assert_not_called()
    assert connector.connection.sql(inventory).fetchall() == before


@pytest.mark.parametrize(("block", "message"), [
    (None, "group_output"), ([], "group_output"), ({}, "montage"),
    ({**_group_config(), "unexpected": True}, "unexpected"),
    ({**_group_config(), "montage": "other"}, "montage"),
    ({"montage": "single_provider"}, "audiences"),
    ({**_group_config(), "audiences": []}, "audiences"),
    *[({**_group_config(), "audiences": {"finance": declaration}}, message)
      for declaration, message in [
          ([], "finance"), ({}, "entities"), ({"entities": []}, "entities"),
          ({"entities": "A"}, "entities"), ({"entities": ["A", 2]}, "entities"),
          ({"entities": ["A", "A"]}, "entities"), ({"entities": ["A"], "extra": True}, "extra"),
      ]],
    ({**_group_config(), "audiences": {"Finance": {"entities": ["A"]}}}, "Finance"),
])
def test_invalid_group_declaration_has_no_effect(group_provider, block, message):
    _assert_group_refusal(group_provider, lambda: _publisher(group_provider, group_output=block), ValueError, message)


@pytest.mark.parametrize(("env", "message"), [
    ({}, "declare group_output in config.yaml"),
    *[({"group_output": {**_group_config(), "montage": m}}, f"{m}.*not qualified")
      for m in ("consolidation_copy", "federation")],
])
def test_group_montage_refusals(group_provider, env, message):
    runtime = _publisher(group_provider, **env)
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue()), ValueError, message)


@pytest.mark.parametrize(("name", "audience", "message"), [
    ("revenu", "eu__finance", "Invalid audience"), ("revenu__eu", "finance", "Invalid name"),
    ("revenu", "Finance", "Invalid audience"), ("Revenu", "finance", "Invalid name"),
    ("revenu_", "finance", "Invalid name"), ("_revenu", "finance", "Invalid name"),
    ("revenu", "finance_", "Invalid audience"), ("revenu\n", "finance", "Invalid name"),
    ("rev.enu", "finance", "Invalid name"), ("revenu", "unknown", "Unknown.*audience"),
])
def test_group_names_are_injective(group_provider, name, audience, message):
    runtime = _publisher(group_provider, group_output=_group_config())
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue(), name=name, audience=audience),
                          ValueError, message)


def test_group_requires_atlas_root_and_obeys_union_rows(group_provider):
    runtime = _publisher(group_provider, group_output=_group_config())
    _assert_group_refusal(group_provider, lambda: _publish(runtime, SemanticQuery("entites", metrics=["nombre_entites"])),
                          ValueError, "Atlas root model")
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue()), SemanticQueryError, "union_rows")


@pytest.mark.parametrize(("query", "expected"), [
    (_revenue(), [(Decimal("395.00"),)]),
    (_revenue(group_by=["mois_fiscal"]), [("2026-01-01", Decimal("320.00")), ("2026-02-01", None)]),
])
def test_group_combine_writes_the_governed_select(combined, group_provider, query, expected):
    _, engine, raw = combined
    _, connector = group_provider
    engine.query(query)
    runtime = _publisher(group_provider, group_output=_group_config())
    with _assert_single_group_write(connector) as write:
        fqn = _publish(runtime, query)
    assert fqn == "memory.reports_dev.revenu__finance"
    write.assert_called_once_with(fqn, raw.sql[-1], "overwrite")
    rows = connector.connection.sql(f"SELECT * FROM {fqn} ORDER BY ALL").fetchall()
    if query.group_by:
        rows = [(month.isoformat(), amount) for month, amount in rows]
    assert rows == expected


def test_group_republication_replaces_table_without_grants(group_provider):
    _, connector = group_provider
    runtime = _publisher(group_provider, group_output=_group_config())
    query = _revenue(group_by=["entite"])
    with (
        patch.object(connector, "execute_sql_with_metadata", wraps=connector.execute_sql_with_metadata) as execute,
        patch.object(connector, "_execute_command", wraps=connector._execute_command) as command,
        patch.object(connector, "connection", wraps=connector.connection) as connection,
    ):
        fqn = _publish(runtime, query)
        assert fqn == "memory.reports_dev.revenu__finance"
        rows_sql = f"SELECT * FROM {fqn} ORDER BY entite"
        expected = [("A", Decimal("215.00")), ("B", Decimal("180.00"))]
        assert connector.connection.sql(rows_sql).fetchall() == expected
        connector.connection.execute(f"INSERT INTO {fqn} VALUES ('stale', 0)")
        assert _publish(runtime, query) == fqn
        statements = [call.args[0].upper() for spy in (execute, command, connection.execute, connection.sql)
                      for call in spy.call_args_list]
        assert any("CREATE OR REPLACE TABLE" in sql for sql in statements)
        assert all("GRANT" not in sql for sql in statements)
    assert connector.connection.sql(rows_sql).fetchall() == expected


def test_group_union_rows_and_audiences_have_separate_tables(group_provider):
    _, connector = group_provider
    runtime = _publisher(group_provider, group_output=_group_config())
    with _assert_single_group_write(connector):
        full = _publish(runtime, _revenue(group_by=["entite"]))
    query = _revenue(filters=[{"column": "revenu_net.entite", "operator": "eq", "value": "A"}])
    with _assert_single_group_write(connector):
        pinned = _publish(runtime, query, audience="local_a")
    assert connector.connection.sql(f"SELECT * FROM {full} ORDER BY entite").fetchall() == [
        ("A", Decimal("215.00")), ("B", Decimal("180.00")),
    ]
    assert connector.connection.sql(f"SELECT * FROM {pinned}").fetchall() == [(Decimal("215.00"),)]


@pytest.mark.parametrize("column", ["entite", "revenu_net.entite"])
def test_group_in_filter_narrows_entitlement(combined, group_provider, column):
    _, connector = group_provider
    runtime = _publisher(group_provider, group_output=_group_config())
    query = _revenue(filters=[{"column": column, "operator": "in", "value": ["A", "A"]}])
    fqn = _publish(runtime, query, audience="local_a")
    assert connector.connection.sql(f"SELECT * FROM {fqn}").fetchall() == [(Decimal("215.00"),)]


@pytest.mark.parametrize("filters", [[], [{"column": "entites.entite", "operator": "eq", "value": "A"}]],
                         ids=["all-entities", "joined-homonym-does-not-narrow"])
def test_group_missing_entities_in_manifest_order(combined, group_provider, filters):
    config = _group_config()
    config["audiences"]["other"] = {"entities": ["X"]}
    runtime = _publisher(group_provider, group_output=config)
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue(filters=filters), audience="other"),
                          ValueError, "entities: A, B")


def test_group_refuses_unbound_filter(combined, group_provider):
    runtime = _publisher(group_provider, group_output=_group_config())
    query = _revenue(filters=[{"column": "entite", "operator": "eq", "value": "A"}])
    resolved, mode, certifications = runtime._resolve_publication(query, None, None, object_type="table")
    with patch.object(runtime, "_resolve_publication", return_value=(
        replace(resolved, filter_dimensions={}), mode, certifications,
    )):
        _assert_group_refusal(group_provider, lambda: _publish(runtime, query),
                              PublicationRefused, "Unbound Group output filter: entite")


@pytest.mark.parametrize(("audience", "operator", "value", "missing"), [
    ("local_a", "in", ["A", "B"], "B"),
    ("local_a", "eq", "B", "B"),
    ("other", "eq", "A", "A"),
])
def test_group_refuses_missing_filtered_entitlements(combined, group_provider, audience, operator, value, missing):
    config = _group_config()
    config["audiences"]["other"] = {"entities": ["X"]}
    runtime = _publisher(group_provider, group_output=config)
    query = _revenue(filters=[{"column": "entite", "operator": operator, "value": value}])
    _assert_group_refusal(group_provider, lambda: _publish(runtime, query, audience=audience),
                          ValueError, rf"entities: {missing}\Z")


def test_group_reports_missing_entities_in_non_alphabetical_manifest_order(combined, group_provider):
    root, _, _ = combined
    path = root / "export.yaml"
    manifest = _load(path)
    manifest["scope"]["expected_entities"].reverse()
    _write_yaml(path, manifest)
    config = _group_config()
    config["audiences"]["other"] = {"entities": ["X"]}
    runtime = _publisher(group_provider, group_output=config)
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue(), audience="other"),
                          ValueError, r"entities: B, A\Z")


@pytest.mark.parametrize("relation", ["main.atlas_revenu_net", "main.atlas_entites"])
def test_group_checks_all_physical_sources(combined, group_provider, relation):
    _, connector = group_provider
    runtime = _publisher(group_provider, group_output=_group_config())
    connector.connection.execute(f"DROP VIEW {relation}")
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue(group_by=["entites.segment"])),
                          ValueError, relation)


@pytest.mark.parametrize("missing", ["write_table", "table_exists", "overwrite"])
def test_group_requires_publication_and_catalog_contracts(combined, group_provider, monkeypatch, missing):
    from skifer.core.connector import ConnectorCapabilities

    _, connector = group_provider
    if missing == "overwrite":
        monkeypatch.setattr(connector, "capabilities", ConnectorCapabilities("duckdb", {"append"}))
    else:
        monkeypatch.setattr(connector, missing, None)
    runtime = _publisher(group_provider, group_output=_group_config())
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue()), ValueError, missing)


@pytest.mark.parametrize("policy_model", ["entites", "revenu_net"], ids=["joined", "root"])
@pytest.mark.parametrize(("context", "error", "reason"), [
    (ConsumerContext("reader", "dashboard", user_id="A"), PublicationRefused, "row policy"),
    (None, SemanticAccessDenied, "ROW_POLICY_IDENTITY_MISSING"),
], ids=["with-identity", "without-identity"])
def test_group_refuses_row_policy(combined, group_provider, policy_model, context, error, reason):
    models, _ = group_provider
    path = models / f"{policy_model}.yaml"
    document = _load(path)
    document["models"][0]["row_policy"] = {"column": "entite", "attribute": "user_id"}
    _write_yaml(path, document)
    runtime = _publisher(group_provider, group_output=_group_config())
    query = _revenue(group_by=["entites.segment"])
    _assert_group_refusal(group_provider, lambda: _publish(runtime, query, consumer_context=context),
                          error, reason)


@pytest.mark.parametrize("certify_root", [True, False])
def test_group_certification_covers_preflight_and_joined_source(combined, group_provider, certify_root):
    from skifer.semantic.access_policy import SemanticAccessDenied
    from unittest.mock import Mock
    from skifer.observability.certification_store import SqliteCertificationStore
    from tests.test_atlas_completeness import CLOSE, JAN, counts, promoted

    root = "main.atlas_revenu_net"
    store = Mock(wraps=SqliteCertificationStore(":memory:"))
    runtime = _publisher(group_provider, group_output=_group_config(), semantic_certification_policy="enforce")
    runtime.certification_store = store
    if certify_root:
        promoted(runtime, root, CLOSE, counts(("A", JAN, 1), ("B", JAN, 1)))
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue(group_by=["entites.segment"])),
                          SemanticAccessDenied, "MISSING")
    assert [call.args[0] for call in store.get_certification.call_args_list] == (
        [root, root, "main.atlas_entites"] if certify_root else [root]
    )


@pytest.mark.parametrize(("field", "message"), [("schema", "target_schema"), ("catalog", "catalog")])
def test_group_rejects_unsafe_target_namespace(combined, group_provider, field, message):
    runtime = _publisher(group_provider, group_output=_group_config())
    if field == "catalog":
        runtime.core.db = "unsafe.catalog"
    else:
        runtime.core.config["environments"]["DEV"]["semantic_views_schema"] = "unsafe.schema"
    _assert_group_refusal(group_provider, lambda: _publish(runtime, _revenue()), ValueError, message)


@pytest.mark.parametrize(("operator", "value", "message"), [
    ("neq", "A", "eq or in"), ("eq", "X", "declared entity"), ("in", ["A", "X"], "declared entity"),
])
def test_group_union_rows_refuses_unprovable_entity_selection(group_provider, operator, value, message):
    runtime = _publisher(group_provider, group_output=_group_config())
    query = _revenue(group_by=["entite"], filters=[{"column": "entite", "operator": operator, "value": value}])
    _assert_group_refusal(group_provider, lambda: _publish(runtime, query), ValueError, message)


@pytest.mark.parametrize("joined", [False, True])
def test_derived_component_completeness_keeps_partial_month_null(export, joined):
    from datetime import date
    from tests.test_atlas_export_contract import _derived_export

    root, engine, backend = export
    manifest = _manifest()
    _derived_export(root, manifest)
    for metric in manifest["models"][0]["metrics"]:
        metric["multi_entity"] = "combine_results"
    _write_yaml(root / "export.yaml", manifest)
    path = root / "models/semantic_catalog.yaml"
    catalog = _load(path)
    catalog["models"][0]["metrics"].append("double_revenu")
    _write_yaml(path, catalog)
    engine.reload_catalog()
    # Both entities share a segment, so the join preserves each month's population.
    backend.connection.execute("UPDATE referentiel_entites SET segment = 'Groupe'")
    groups = ["mois_fiscal", "entites.segment"] if joined else ["mois_fiscal"]
    query = SemanticQuery("revenu_net", metrics=["double_revenu"], group_by=groups)
    january, february = sorted(engine.query(query))
    assert (january[0], january[-1]) == (date(2026, 1, 1), Decimal("640.00"))
    assert (february[0], february[-1]) == (date(2026, 2, 1), None)
    assert ("JOIN" in backend.sql[-1].upper()) == joined
    # Only the component has a raw amount column. Keep its guard as well as the derived guard.
    assert 'COUNT(*) = COUNT(m0."revenu_net")' in backend.sql[-1]
