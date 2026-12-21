"""Contract tests for the exported ``atlas-export/v1`` fixture."""

from __future__ import annotations

from copy import deepcopy
from datetime import timedelta
import hashlib
from pathlib import Path
import shutil

import jsonschema
import pytest
import yaml

from skifer.semantic.atlas_export import check_export
from skifer.semantic.calendar import parse_calendar

from tests.test_atlas_contract import atlas_runtime  # noqa: F401


ROOT = Path(__file__).parents[1]
FIXTURE = Path(__file__).parent / "fixtures/atlas"
SCHEMA_PATH = ROOT / "schemas/skifer-atlas-export.schema.json"
RULE_IDS = {f"R{number}" for number in range(1, 17)}


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _manifest() -> dict:
    return _load(FIXTURE / "export.yaml")


def _copy_fixture(tmp_path: Path) -> Path:
    target = tmp_path / "atlas"
    shutil.copytree(FIXTURE, target)
    return target


def _write_yaml(path: Path, payload: dict) -> None:
    path.write_text(yaml.safe_dump(payload, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _refresh_artifact(manifest: dict, root: Path, relative: str) -> None:
    digest = _sha256(root / relative)
    next(item for item in manifest["artifacts"] if item["path"] == relative)["sha256"] = digest
    for item in manifest["provenance"]["definitions"]:
        if item["path"] == relative:
            item["sha256"] = digest


def _mutate_file(root: Path, manifest: dict, relative: str, mutate) -> None:
    payload = _load(root / relative)
    mutate(payload)
    _write_yaml(root / relative, payload)
    _refresh_artifact(manifest, root, relative)


def _r1_hash(root, manifest):
    manifest["artifacts"][0]["sha256"] = "0" * 64


def _r1_missing_view(root, manifest):
    manifest["artifacts"] = [item for item in manifest["artifacts"] if item["role"] != "view"]


def _r2_version(root, manifest):
    manifest["provenance"]["definitions"][0]["version"] = 5


def _r2_measure(root, manifest):
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", lambda d: d["graph"]["nodes"][-1]["measures"][0].__setitem__(1, "autre"))


def _r2_definition_hash(root, manifest):
    payload = (root / "kpi/revenu-net.yaml").read_text(encoding="utf-8")
    (root / "kpi/revenu-net.yaml").write_text(payload + "\n", encoding="utf-8")
    digest = _sha256(root / "kpi/revenu-net.yaml")
    next(item for item in manifest["artifacts"] if item["role"] == "definition")["sha256"] = digest


def _r2_unknown_kpi(root, manifest):
    manifest["models"][0]["kpi"] = "inconnu"


def _remove_entity_from_group_by(root, manifest):
    def mutate(document):
        graph = document["graph"]
        output = next(node for node in graph["nodes"] if node["id"] == graph["output"])
        output["group_by"].remove(manifest["scope"]["entity_dimension"])
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", mutate)


def _r3_version(root, manifest):
    _mutate_file(
        root,
        manifest,
        manifest["calendars"][0]["path"],
        lambda calendar: calendar.__setitem__("version", "2026.2"),
    )


def _r3_frozen_key(root, manifest):
    relative = manifest["provenance"]["definitions"][0]["path"]
    path = root / relative
    path.write_bytes(path.read_bytes().replace(b"key: fiscal_nordis", b"key: fiscal-nordis"))
    _refresh_artifact(manifest, root, relative)


def _r4_grain(root, manifest):
    calendar = manifest["calendars"][0]
    calendar["requested_grain"] = "quarter"


def _remove_period_request(manifest):
    calendar = manifest["calendars"][0]
    del calendar["requested_grain"], calendar["relation"]


def _compute_month_without_period(root, manifest):
    def mutate(document):
        node = next(node for node in document["graph"]["nodes"] if node["type"] == "temporal")
        node.update(type="compute", column=node.pop("target"), column_type="date",
                    expr="CAST(DATE_TRUNC('month', date_facture) AS DATE)")
        del node["operation"], node["grain"]
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", mutate)


def _r5_gap(root, manifest):
    _mutate_file(
        root,
        manifest,
        manifest["calendars"][0]["path"],
        lambda calendar: calendar["periods"][1].__setitem__("start", "2026-01-27"),
    )


def _r5_overlap(root, manifest):
    _mutate_file(
        root,
        manifest,
        manifest["calendars"][0]["path"],
        lambda calendar: calendar["periods"][1].__setitem__("start", "2026-01-25"),
    )


def _r6_bridge(root, manifest):
    _mutate_file(root, manifest, "bridge.yaml", lambda d: d["contract"]["grain"].remove("entite"))


def _r7_model(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0].__setitem__("calendar", "autre"))


def _r7_unknown_model_calendar(root, manifest):
    manifest["models"][0]["calendar"] = "inconnu"


def _r8_missing(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0]["metrics"][0].pop("additivity"))


def _r8_delivered_marker_missing(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0].pop("metadata"))


def _r8_manifest_link_wrong(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml",
                 lambda d: d["models"][0]["metadata"].update(atlas_manifest="../other.yaml"))


def _r8_divergent(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0]["metrics"][0].__setitem__("additivity", "non_additive"))


def _r9_semantics(root, manifest, additivity, dimensions=None):
    metric = manifest["models"][0]["metrics"][0]
    metric["multi_entity"] = "combine_results"
    metric["additivity"] = additivity
    metric.pop("non_additive_dimensions", None)
    if dimensions:
        metric["non_additive_dimensions"] = dimensions
    def mutate(document):
        semantic = document["models"][0]["metrics"][0]
        semantic["additivity"] = additivity
        semantic.pop("non_additive_dimensions", None)
        if dimensions:
            semantic["non_additive_dimensions"] = dimensions
    _mutate_file(root, manifest, "models/revenu_net.yaml", mutate)


def _r9_non_additive(root, manifest):
    _r9_semantics(root, manifest, "non_additive")


def _r9_entity_dimension(root, manifest):
    _r9_semantics(root, manifest, "semi_additive", ["entite"])


def _r9_calendars(root, manifest):
    manifest["models"][0]["metrics"][0]["multi_entity"] = "combine_results"
    second = deepcopy(manifest["calendars"][0])
    second["key"] = "fiscal_sud"
    second["path"] = "calendars/fiscal_sud.yaml"
    source = _load(root / manifest["calendars"][0]["path"])
    source["key"] = "fiscal_sud"
    _write_yaml(root / second["path"], source)
    manifest["artifacts"].append(
        {"path": second["path"], "role": "calendar", "sha256": _sha256(root / second["path"])}
    )
    manifest["calendars"].append(second)
    manifest["scope"]["expected_entities"][1]["calendar"] = "fiscal_sud"


def _r10_currency(root, manifest):
    manifest["scope"]["expected_entities"][1]["currency"] = "SEK"


def _r10_missing_currency(root, manifest):
    del manifest["scope"]["expected_entities"][1]["currency"]
    manifest["models"][0]["metrics"][0]["currency_conversion"] = {
        "to": "EUR", "rate_relation": "rates", "rate_date": "period_end",
    }


def _r11_empty_dates(root, manifest):
    manifest["models"][0]["date_columns"] = []


def _r11_missing(root, manifest):
    manifest["models"][0]["date_columns"] = [{"relation": "main.other", "column": "other_date", "timezone": "Europe/Paris"}]


def _r11_timezone(root, manifest):
    _rewrite_view(root, manifest, lambda sql: sql.replace(_DATE_BETWEEN, _DATE_BOUNDS))
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"


def _r11_calendar_timezone(root, manifest):
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"
    def mutate(document):
        source = next(node for node in document["graph"]["nodes"] if node["type"] == "source")
        next(column for column in source["columns"] if column["name"] == "date_facture")["timezone"] = "UTC"
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", mutate)


def _rewrite_view(root, manifest, replace):
    path = root / "views/revenu_net.sql"
    old = path.read_text(encoding="utf-8")
    new = replace(old)
    assert new != old
    path.write_text(new, encoding="utf-8")
    _refresh_artifact(manifest, root, "views/revenu_net.sql")


_DATE_BETWEEN = "i.date_facture BETWEEN c.start_date AND c.end_date"
_DATE_BOUNDS = "i.date_facture >= c.start_date AND i.date_facture <= c.end_date"
_CALENDAR_JOIN = "LEFT JOIN cal_fiscal_nordis_month AS c\n    ON " + _DATE_BETWEEN


def _r11_between_undeclared(root, manifest):
    assert _DATE_BETWEEN in (root / "views/revenu_net.sql").read_text()
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"


def _where_sql(sql):
    return sql.replace(
        _CALENDAR_JOIN,
        "JOIN cal_fiscal_nordis_month AS c ON TRUE\n  WHERE " + _DATE_BOUNDS,
    ).replace(_DATE_BETWEEN, _DATE_BOUNDS)


def _r11_date_comparison_in_where(root, manifest):
    _rewrite_view(root, manifest, _where_sql)
    manifest["models"][0]["date_columns"] = [
        {"relation": "main.other", "column": "other_date", "timezone": "Europe/Paris"}
    ]


def _r11_unqualified(root, manifest):
    _rewrite_view(root, manifest, lambda sql: sql.replace(_DATE_BETWEEN, _DATE_BETWEEN.removeprefix("i.")))


def _r11_implicit(root, manifest):
    implicit = ", cal_fiscal_nordis_month AS c\n  WHERE " + _DATE_BETWEEN
    _rewrite_view(root, manifest, lambda sql: sql.replace(_CALENDAR_JOIN, implicit))


def _r11_definition_timezone_missing(root, manifest):
    def mutate(document):
        source = next(node for node in document["graph"]["nodes"] if node["type"] == "source")
        next(column for column in source["columns"] if column["name"] == "date_facture").pop("timezone")
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", mutate)


def _r13_artifact(root, manifest):
    duplicate = deepcopy(manifest["artifacts"][0])
    duplicate["sha256"] = "0" * 64
    manifest["artifacts"].append(duplicate)


def _r13_calendar(root, manifest):
    manifest["calendars"].append(deepcopy(manifest["calendars"][0]))


def _r13_artifact_casefold(root, manifest):
    duplicate = deepcopy(manifest["artifacts"][1])
    duplicate["path"] = duplicate["path"].upper()
    manifest["artifacts"].append(duplicate)


def _r13_definition(root, manifest):
    manifest["provenance"]["definitions"].append(deepcopy(manifest["provenance"]["definitions"][0]))


def _r13_model(root, manifest):
    manifest["models"].append(deepcopy(manifest["models"][0]))


def _r13_entity(root, manifest):
    manifest["scope"]["expected_entities"].append(deepcopy(manifest["scope"]["expected_entities"][0]))


def _r13_metric(root, manifest):
    manifest["models"][0]["metrics"].append(deepcopy(manifest["models"][0]["metrics"][0]))


def _r14_view(root, manifest):
    model = manifest["models"][0]
    model["metrics"][0]["last_value"] = {
        "relation": model["relation"], "order_by": "mois_fiscal", "as_of": "period_end",
    }
    rank = {"partition_by": ["entite"], "order_by": [["mois_fiscal", "desc"]], "tiebreak": [["revenu_net", "asc"]]}
    _mutate_file(root, manifest, model["pipeline"], lambda bridge: bridge.update(keep_rank=rank))


def _r12_verdict(root, manifest):
    next(item for item in manifest["targets"] if item["target"] == "duckdb")["capabilities"]["op:col"] = "refused"


def _r12_unknown(root, manifest):
    manifest["targets"][0]["capabilities"]["calc:unknown"] = "supported"


def _r15_bridge(field=None, value=None):
    def mutate(root, manifest):
        def change(bridge):
            if field is None:
                del bridge["contract"]["completeness"]
            else:
                bridge["contract"]["completeness"][field] = value
        _mutate_file(root, manifest, "bridge.yaml", change)
    return mutate


def _derived_export(root, manifest):
    metric = {"name": "double_revenu", "expr": "revenu_net * 2"}
    manifest["models"][0]["metrics"].append({**metric, "unit": "currency", "currency": "EUR",
                                             "multi_entity": "union_rows"})
    _mutate_file(root, manifest, "models/revenu_net.yaml",
                 lambda d: d["models"][0]["metrics"].append({**metric, "type": "derived"}))
    def add_output(d):
        graph = d["graph"]
        graph["nodes"].append({"id": "total", "type": "metric_op", "inputs": [graph["output"]],
                               "order": "aggregate_first", "metrics": [metric]})
        graph["output"] = "total"
    _mutate_file(root, manifest, "kpi/revenu-net.yaml", add_output)


def _r16_expr(root, manifest):
    _derived_export(root, manifest)
    assert check_export(root, manifest) == []
    manifest["models"][0]["metrics"][-1]["expr"] = "revenu_net * 3"


MUTATIONS = [
    pytest.param("R16", _r16_expr, id="R16-expression"),
    pytest.param("R1", _r1_hash, id="R1-artifact-hash"),
    pytest.param("R1", _r1_missing_view, id="R1-view-missing-from-artifacts"),
    pytest.param("R2", _r2_version, id="R2-kpi-version"),
    pytest.param("R2", _r2_measure, id="R2-measure-name"),
    pytest.param("R2", _r2_definition_hash, id="R2-definition-hash"),
    pytest.param("R2", _r2_unknown_kpi, id="R2-unknown-kpi"),
    pytest.param("R2", _remove_entity_from_group_by, id="R2-two-entities-outside-group-by"),
    pytest.param("R3", _r3_version, id="R3-calendar-version"),
    pytest.param("R3", _r3_frozen_key, id="R3-frozen-hyphenated-calendar"),
    pytest.param("R4", _r4_grain, id="R4-requested-quarter"),
    pytest.param("R5", _r5_gap, id="R5-gap"),
    pytest.param("R5", _r5_overlap, id="R5-overlap"),
    pytest.param("R6", _r6_bridge, id="R6-entity-removed-from-bridge-grain"),
    pytest.param("R7", _r7_model, id="R7-semantic-calendar-divergent"),
    pytest.param("R7", _r7_unknown_model_calendar, id="R7-unknown-model-calendar"),
    pytest.param("R8", _r8_missing, id="R8-semantic-additivity-missing"),
    pytest.param("R8", _r8_delivered_marker_missing, id="R8-delivered-marker-missing"),
    pytest.param("R8", _r8_manifest_link_wrong, id="R8-manifest-link-wrong"),
    pytest.param("R8", _r8_divergent, id="R8-semantic-additivity-divergent"),
    pytest.param("R9", _r9_non_additive, id="R9-combine-non-additive"),
    pytest.param("R9", _r9_entity_dimension, id="R9-combine-entity-non-additive"),
    pytest.param("R9", _r9_calendars, id="R9-combine-different-calendars"),
    pytest.param("R10", _r10_currency, id="R10-mixed-currencies-without-conversion"),
    pytest.param("R10", _r10_missing_currency, id="R10-entity-currency-missing"),
    pytest.param("R11", _r11_empty_dates, id="R11-empty-date-columns"),
    pytest.param("R11", _r11_missing, id="R11-date-column-missing"),
    pytest.param("R11", _r11_timezone, id="R11-timezone-divergent"),
    pytest.param("R11", _r11_calendar_timezone, id="R11-calendar-timezone-divergent"),
    pytest.param("R11", _r11_between_undeclared, id="R11-between-undeclared"),
    pytest.param("R11", _r11_date_comparison_in_where, id="R11-date-comparison-in-where"),
    pytest.param("R11", _r11_unqualified, id="R11-unqualified-column"),
    pytest.param("R11", _r11_implicit, id="R11-implicit-calendar-join"),
    pytest.param("R11", _r11_definition_timezone_missing, id="R11-definition-timezone-missing"),
    pytest.param("R12", _r12_verdict, id="R12-duckdb-projection-verdict"),
    pytest.param("R12", _r12_unknown, id="R12-unknown-capability"),
    pytest.param("R13", _r13_artifact, id="R13-duplicate-artifact"),
    pytest.param("R13", _r13_calendar, id="R13-duplicate-calendar"),
    pytest.param("R13", _r13_artifact_casefold, id="R13-duplicate-artifact-casefold"),
    pytest.param("R13", _r13_definition, id="R13-duplicate-definition-kpi"),
    pytest.param("R13", _r13_model, id="R13-duplicate-model-key"),
    pytest.param("R13", _r13_entity, id="R13-duplicate-entity-id"),
    pytest.param("R13", _r13_metric, id="R13-duplicate-metric-name"),
    pytest.param("R14", _r14_view, id="R14-view-path"),
    pytest.param("R15", _r15_bridge(), id="R15-absent"),
    pytest.param("R15", _r15_bridge("entity_column", "mois_fiscal"), id="R15-entity"),
    pytest.param("R15", _r15_bridge("period_column", "entite"), id="R15-period"),
    pytest.param("R15", _r15_bridge("expected_entities", ["A"]), id="R15-members"),
    pytest.param("R15", _r15_bridge("expected_entities", ["B", "A"]), id="R15-order"),
]


def test_export_fixture_passes():
    assert check_export(FIXTURE, _manifest()) == []


def test_last_value_export_fixture_passes():
    root = FIXTURE / "last_value"
    assert check_export(root, _load(root / "export.yaml")) == []


def test_count_allows_entity_without_currency(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    metric = manifest["models"][0]["metrics"][0]
    metric["unit"] = "count"
    del metric["currency"], manifest["scope"]["expected_entities"][1]["currency"]
    assert check_export(root, manifest) == []


def test_missing_currency_names_entity_and_metric(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _r10_missing_currency(root, manifest)
    assert check_export(root, manifest) == [("R10", "missing currency for entity 'B': revenu_net")]


def _view_without_calendar(root, manifest):
    _rewrite_view(root, manifest, lambda _: """CREATE VIEW main.atlas_revenu_net AS
SELECT CAST(DATE_TRUNC('month', f.date_facture) AS DATE) AS mois_fiscal, f.entite,
       SUM(f.montant_ttc - f.montant_taxes - f.avoirs) AS revenu_net
FROM main.fact_facturation AS f WHERE f.statut = 'validée'
GROUP BY mois_fiscal, f.entite""")


def test_empty_date_columns_without_calendar_comparison(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _view_without_calendar(root, manifest)
    _r11_empty_dates(root, manifest)
    assert check_export(root, manifest) == []


def test_calendar_without_period_request(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _view_without_calendar(root, manifest)
    _compute_month_without_period(root, manifest)
    _remove_period_request(manifest)
    assert check_export(root, manifest) == []


@pytest.mark.parametrize("temporal", [True, False], ids=["missing-request", "unexpected-request"])
def test_period_request_matches_temporal_node(tmp_path, temporal):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    if temporal:
        _remove_period_request(manifest)
    else:
        _compute_month_without_period(root, manifest)
    (rule, reason), = check_export(root, manifest)
    assert rule == "R4" and manifest["calendars"][0]["key"] in reason


def test_single_entity_appended_after_group_by(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    manifest["scope"]["expected_entities"].pop()
    _r15_bridge("expected_entities", ["A"])(root, manifest)
    _remove_entity_from_group_by(root, manifest)
    def single_entity_view(sql):
        return (sql.replace("    entite,\n    SUM(montant_ht)", "    'A' AS entite,\n    SUM(montant_ht)")
                .replace("entite IN ('A', 'B')", "entite = 'A'")
                .replace("GROUP BY\n    mois_fiscal,\n    entite", "GROUP BY\n    mois_fiscal"))

    _rewrite_view(root, manifest, single_entity_view)
    assert check_export(root, manifest) == []

    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0]["dimensions"].reverse())
    assert [rule for rule, _ in check_export(root, manifest)] == ["R2"]


@pytest.mark.parametrize(("expected", "mutate"), MUTATIONS)
def test_cross_file_rule_mutations_are_isolated(tmp_path, expected, mutate):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    mutate(root, manifest)
    errors = check_export(root, manifest)
    assert {rule for rule, _ in errors} == {expected}, errors


def test_mutation_sentinel_covers_every_rule():
    assert {item.values[0] for item in MUTATIONS} == RULE_IDS


@pytest.mark.parametrize(("field", "value"), [
    ("k", 2), ("order_by", "cycle_id"), ("direction", "asc"), ("relation", "demo.scores"),
])
def test_r14_checks_each_metric(field, value):
    root = FIXTURE / "last_value"
    manifest = _load(root / "export.yaml")
    metric = manifest["models"][0]["metrics"][1]
    metric["last_value"][field] = value
    (rule, reason), = check_export(root, manifest)
    assert rule == "R14" and metric["name"] in reason


def test_r14_requires_keep_rank(tmp_path):
    root = _copy_fixture(tmp_path) / "last_value"
    manifest = _load(root / "export.yaml")
    _mutate_file(root, manifest, "bridge.yaml", lambda bridge: bridge.pop("keep_rank"))
    assert [rule for rule, _ in check_export(root, manifest)] == ["R14", "R14"]


def test_r14_reports_view_path_even_if_the_view_reference_is_missing():
    root = FIXTURE / "last_value"
    manifest = _load(root / "export.yaml")
    manifest["build"] = {"path": "view", "input_dialect": "duckdb"}
    assert [rule for rule, _ in check_export(root, manifest)] == ["R1", "R14", "R14"]


def test_r14_accepts_legacy_last_value_and_explicit_rank(tmp_path):
    root = _copy_fixture(tmp_path) / "last_value"
    manifest = _load(root / "export.yaml")
    metrics = manifest["models"][0]["metrics"]
    for metric in metrics:
        del metric["last_value"]["k"], metric["last_value"]["direction"]
    assert check_export(root, manifest) == []

    for metric in metrics:
        metric["last_value"].update(k=2, direction="asc")
    _mutate_file(root, manifest, "bridge.yaml", lambda bridge: bridge["keep_rank"].update(
        k=2, order_by=[["scored_at", "asc"], ["score", "desc"]],
    ))
    assert check_export(root, manifest) == []


@pytest.mark.parametrize(("field", "value"), [("k", 0), ("k", True), ("k", 1.5), ("direction", "latest")])
def test_schema_refuses_invalid_last_value_rank(field, value):
    manifest = _load(FIXTURE / "last_value/export.yaml")
    manifest["models"][0]["metrics"][0]["last_value"][field] = value
    with pytest.raises(jsonschema.ValidationError) as error:
        jsonschema.Draft7Validator(_load(SCHEMA_PATH)).validate(manifest)
    assert tuple(error.value.absolute_path) == ("models", 0, "metrics", 0, "last_value", field)


@pytest.mark.parametrize(
    ("mutate", "validator_name", "path"),
    [
        pytest.param(lambda m: m["provenance"]["components"].__setitem__("other", {}), "additionalProperties", ("provenance", "components"), id="closed-components"),
        pytest.param(lambda m: m["provenance"]["components"].pop("sql_parser"), "required", ("provenance", "components"), id="sql-parser-required"),
        pytest.param(lambda m: m["models"][0]["metrics"][0].pop("additivity"), "required", ("models", 0, "metrics", 0), id="manifest-additivity-required"),
        pytest.param(lambda m: (m["models"][0]["metrics"][0].__setitem__("additivity", "semi_additive"), m["models"][0]["metrics"][0].pop("non_additive_dimensions", None)), "required", ("models", 0, "metrics", 0), id="semi-additive-dimensions-required"),
        pytest.param(lambda m: (m["models"][0]["metrics"][0].__setitem__("non_additive_dimensions", ["entite"])), "not", ("models", 0, "metrics", 0), id="dimensions-forbidden-when-additive"),
        pytest.param(lambda m: m["build"].pop("input_dialect"), "required", ("build",), id="view-input-dialect-required"),
        pytest.param(lambda m: (m["build"].__setitem__("path", "pipeline"), m["build"].__setitem__("input_dialect", "duckdb")), "not", ("build",), id="pipeline-input-dialect-forbidden"),
        pytest.param(lambda m: m["models"][0].pop("completeness"), "required", ("models", 0), id="completeness-required"),
        pytest.param(lambda m: m["models"][0].pop("kpi"), "required", ("models", 0), id="model-kpi-required"),
        pytest.param(lambda m: m["models"][0].__setitem__("calendar", ["fiscal_nordis"]), "type", ("models", 0, "calendar"), id="one-calendar-string"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("key", "fiscal-nordis"), "pattern", ("calendars", 0, "key"), id="calendar-key-identifier"),
        pytest.param(lambda m: m["calendars"][0].pop("relation"), "dependencies", ("calendars", 0), id="grain-requires-relation"),
        pytest.param(lambda m: m["calendars"][0].pop("requested_grain"), "dependencies", ("calendars", 0), id="relation-requires-grain"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("periods", []), "additionalProperties", ("calendars", 0), id="calendar-periods-live-in-file"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("version", "2026.1"), "additionalProperties", ("calendars", 0), id="calendar-version-lives-in-file"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("timezone", "Europe/Paris"), "additionalProperties", ("calendars", 0), id="calendar-timezone-lives-in-file"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("grains", ["month"]), "additionalProperties", ("calendars", 0), id="calendar-grains-live-in-file"),
        pytest.param(lambda m: m.__setitem__("unknown", True), "additionalProperties", (), id="closed-root"),
    ],
)
def test_schema_refusals(mutate, validator_name, path):
    manifest = _manifest()
    mutate(manifest)
    validator = jsonschema.Draft7Validator(_load(SCHEMA_PATH))
    errors = list(validator.iter_errors(manifest))
    assert any(error.validator == validator_name and tuple(error.absolute_path) == path for error in errors), errors


def test_missing_manifest_additivity_has_no_vacuous_conditional_error():
    manifest = _manifest()
    manifest["models"][0]["metrics"][0].pop("additivity")
    errors = list(jsonschema.Draft7Validator(_load(SCHEMA_PATH)).iter_errors(manifest))
    metric_errors = [error for error in errors if tuple(error.absolute_path) == ("models", 0, "metrics", 0)]
    assert any(error.validator == "required" and "additivity" in error.message for error in metric_errors)
    assert not any(error.validator == "required" and "non_additive_dimensions" in error.message for error in metric_errors)


@pytest.mark.parametrize(
    "unsafe",
    ["", "./a", "a/.", "a/", "a//b", "a\n/../b", "/etc/x", "../x", "a/../b", "a\\b", "C:/x", "views/a.sql\n"],
)
def test_schema_refuses_unsafe_relative_paths(unsafe):
    manifest = _manifest()
    manifest["artifacts"][0]["path"] = unsafe
    errors = list(jsonschema.Draft7Validator(_load(SCHEMA_PATH)).iter_errors(manifest))
    assert any(error.validator == "pattern" and tuple(error.absolute_path) == ("artifacts", 0, "path") for error in errors)


@pytest.mark.parametrize("safe", ["..x", "views/revenu_net.sql"])
def test_schema_accepts_safe_relative_path(safe):
    manifest = _manifest()
    manifest["artifacts"][0]["path"] = safe
    jsonschema.Draft7Validator(_load(SCHEMA_PATH)).validate(manifest)


@pytest.mark.parametrize("timezone", ["GMT0", "EST5EDT", "Etc/GMT+5", "Europe/Paris"])
def test_schema_accepts_numbered_timezone_and_capability_key(timezone):
    manifest = _manifest()
    manifest["models"][0]["date_columns"][0]["timezone"] = timezone
    manifest["targets"][0]["capabilities"]["calc:op2"] = "conditional"
    jsonschema.Draft7Validator(_load(SCHEMA_PATH)).validate(manifest)


def test_schema_itself_is_valid_draft_07():
    jsonschema.Draft7Validator.check_schema(_load(SCHEMA_PATH))


def test_combine_results_allows_time_only_semi_additivity(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _r9_semantics(root, manifest, "semi_additive", ["mois_fiscal"])
    assert check_export(root, manifest) == []


def test_between_with_declared_date_column_passes(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    assert _DATE_BETWEEN in (root / manifest["models"][0]["view"]).read_text()
    assert check_export(root, manifest) == []


def test_date_comparison_in_where_with_declared_column_passes(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _rewrite_view(root, manifest, _where_sql)
    assert check_export(root, manifest) == []


def test_periods_are_checked_when_definition_is_invalid(tmp_path):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    _r2_definition_hash(root, manifest)
    _r5_gap(root, manifest)
    assert {rule for rule, _ in check_export(root, manifest)} == {"R2", "R5"}


def test_checker_is_pure_even_on_refusal():
    before = {path.relative_to(FIXTURE): _sha256(path) for path in FIXTURE.rglob("*") if path.is_file()}
    manifest = _manifest()
    _r12_verdict(FIXTURE, manifest)
    assert {rule for rule, _ in check_export(FIXTURE, manifest)} == {"R12"}
    after = {path.relative_to(FIXTURE): _sha256(path) for path in FIXTURE.rglob("*") if path.is_file()}
    assert after == before


def test_exported_calendar_exactly_matches_joined_calendar(atlas_runtime):  # noqa: F811
    _, backend = atlas_runtime
    manifest = _manifest()
    calendars = {
        item["key"]: (parse_calendar(_load(FIXTURE / item["path"])), item["requested_grain"])
        for item in manifest["calendars"]
    }
    actual = backend.connection.execute(
        "SELECT entite, mois_fiscal, date_debut, date_fin FROM main.periodes_fiscales ORDER BY entite, mois_fiscal"
    ).fetchall()
    assert {row[0] for row in actual} == {item["id"] for item in manifest["scope"]["expected_entities"]}
    for entity in manifest["scope"]["expected_entities"]:
        calendar, requested_grain = calendars[entity["calendar"]]
        expected = [
            (period.value, period.start, period.end)
            for period in calendar.periods
            if period.grain == requested_grain
        ]
        observed = [(value, start, end - timedelta(days=1)) for key, value, start, end in actual if key == entity["id"]]
        assert observed == expected

    # Execute the calendar CTE actually used by the exported view on DuckDB.
    from sqlglot import exp, parse_one

    view = (FIXTURE / manifest["models"][0]["view"]).read_text()
    tree = parse_one(view, read="duckdb")
    for item in manifest["calendars"]:
        cte, = [cte for cte in tree.find_all(exp.CTE) if cte.alias == item["relation"]]
        periods = backend.connection.sql(cte.this.sql(dialect="duckdb")).fetchall()
        calendar, grain = calendars[item["key"]]
        assert sorted(periods) == sorted(
            (p.name, p.start, p.end, p.value) for p in calendar.periods if p.grain == grain
        )


def test_d1_definition_differs_only_by_calendar_key(tmp_path):
    root, manifest = _copy_fixture(tmp_path), _manifest()
    relative = manifest["provenance"]["definitions"][0]["path"]
    d1_path = FIXTURE / relative
    _r3_frozen_key(root, manifest)
    original_path = root / relative
    original = _load(original_path)
    d1 = _load(d1_path)
    assert original["semantics"]["calendar"]["key"] == "fiscal-nordis"
    original["semantics"]["calendar"]["key"] = "fiscal_nordis"
    assert original == d1
    original_lines = original_path.read_text(encoding="utf-8").splitlines()
    d1_lines = d1_path.read_text(encoding="utf-8").splitlines()
    assert sum(left != right for left, right in zip(original_lines, d1_lines, strict=True)) == 1


def test_schema_ids_are_stable():
    assert _load(SCHEMA_PATH)["$id"] == "https://skifer.io/schemas/atlas-export/v1"
    semantic = _load(ROOT / "schemas/skifer-semantic-model.schema.json")
    assert semantic["$id"] == "https://skifer.io/schemas/semantic-model/v1"
