"""Contract tests for the reconstructed ``atlas-export/v1`` fixture."""

from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from datetime import date, timedelta
import hashlib
from pathlib import Path
import shutil

import jsonschema
import pytest
from sqlglot import exp, parse_one
import yaml

from skifer.core.capability_matrix import capability

from tests.test_atlas_contract import atlas_runtime  # noqa: F401


ROOT = Path(__file__).parents[1]
FIXTURE = Path(__file__).parent / "fixtures/atlas"
SCHEMA_PATH = ROOT / "schemas/skifer-atlas-export.schema.json"
RULE_IDS = {f"R{number}" for number in range(1, 13)}
IDENTIFIER = __import__("re").compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _error(errors: list[tuple[str, str]], rule: str, message: str) -> None:
    errors.append((rule, message))


def check_export(root: Path, manifest: dict) -> list[tuple[str, str]]:
    """Validate one export without writing anything and return cross-file violations."""
    schema = _load(SCHEMA_PATH)
    jsonschema.Draft7Validator(schema).validate(manifest)
    errors: list[tuple[str, str]] = []

    artifacts = {item["path"]: item for item in manifest["artifacts"]}
    for path, artifact in artifacts.items():
        candidate = root / path
        if not candidate.is_file() or _sha256(candidate) != artifact["sha256"]:
            _error(errors, "R1", f"artifact hash mismatch: {path}")

    references: list[tuple[str, str]] = []
    references.extend((item["path"], "definition") for item in manifest["provenance"]["definitions"])
    for model in manifest["models"]:
        references.extend(((model["model"], "semantic_model"), (model["pipeline"], "pipeline")))
        if "view" in model:
            references.append((model["view"], "view"))
        if ("view" in model) != (manifest["build"]["path"] == "view"):
            _error(errors, "R1", f"view presence does not match build path for {model['key']}")
    for path, role in references:
        if path not in artifacts or artifacts[path]["role"] != role:
            _error(errors, "R1", f"{path} is not declared as {role}")

    definitions: dict[str, dict] = {}
    for declared in manifest["provenance"]["definitions"]:
        path = root / declared["path"]
        if not path.is_file() or _sha256(path) != declared["sha256"]:
            _error(errors, "R2", f"definition hash mismatch: {declared['path']}")
            continue
        definition = _load(path)
        definitions[declared["kpi"]] = definition
        product = definition.get("data_product", {})
        if product.get("id") != declared["kpi"] or product.get("version") != declared["version"]:
            _error(errors, "R2", f"definition identity mismatch: {declared['path']}")

    calendars = {item["key"]: item for item in manifest["calendars"]}
    entity_dimension = manifest["scope"]["entity_dimension"]
    entity_calendars = {item["calendar"] for item in manifest["scope"]["expected_entities"]}

    for model_entry in manifest["models"]:
        model_document = _load(root / model_entry["model"])
        semantic_model = next(
            (item for item in model_document["models"] if item.get("key") == model_entry["key"]), None
        )
        if semantic_model is None:
            _error(errors, "R2", f"semantic model missing: {model_entry['key']}")
            continue
        definition = next(iter(definitions.values()), {})
        nodes = {item["id"]: item for item in definition.get("graph", {}).get("nodes", [])}
        output = nodes.get(definition.get("graph", {}).get("output"), {})
        manifest_metrics = [item["name"] for item in model_entry["metrics"]]
        semantic_metrics = [item["name"] for item in semantic_model.get("metrics", [])]
        semantic_dimensions = [item["name"] for item in semantic_model.get("dimensions", [])]
        output_metrics = [item[1] for item in output.get("measures", [])]
        if (
            output.get("type") != "aggregate"
            or output_metrics != manifest_metrics
            or output_metrics != semantic_metrics
            or output.get("group_by") != semantic_dimensions
        ):
            _error(errors, "R2", f"aggregate output mismatch: {model_entry['key']}")

        calendar_ref = definition.get("semantics", {}).get("calendar", {})
        calendar = calendars.get(model_entry["calendar"])
        if (
            not IDENTIFIER.fullmatch(str(calendar_ref.get("key", "")))
            or calendar is None
            or calendar_ref.get("key") != model_entry["calendar"]
            or calendar_ref.get("version") != calendar.get("version")
        ):
            _error(errors, "R3", f"named calendar mismatch: {model_entry['key']}")

        if calendar is not None:
            requested = calendar["requested_grain"]
            periods = calendar["periods"]
            temporal = next((node for node in nodes.values() if node.get("type") == "temporal"), {})
            if (
                requested not in calendar["grains"]
                or not any(period["grain"] == requested for period in periods)
                or any(period["grain"] not in calendar["grains"] for period in periods)
                or temporal.get("grain") != requested
            ):
                _error(errors, "R4", f"requested grain mismatch: {calendar['key']}")

            by_grain: dict[str, list[dict]] = defaultdict(list)
            for period in periods:
                by_grain[period["grain"]].append(period)
            for grain, grain_periods in by_grain.items():
                ordered = sorted(grain_periods, key=lambda item: item["start"])
                names = [item["name"] for item in ordered]
                values = [item["value"] for item in ordered]
                invalid = len(names) != len(set(names)) or len(values) != len(set(values))
                previous_end = None
                for period in ordered:
                    start = date.fromisoformat(period["start"])
                    end = date.fromisoformat(period["end"])
                    invalid |= start > end or (previous_end is not None and start != previous_end + timedelta(days=1))
                    previous_end = end
                if invalid:
                    _error(errors, "R5", f"invalid {grain} period sequence: {calendar['key']}")

        bridge = _load(root / model_entry["pipeline"])
        bridge_grain = bridge.get("contract", {}).get("grain", [])
        if (
            entity_dimension not in semantic_dimensions
            or model_entry["time_dimension"] not in semantic_dimensions
            or entity_dimension not in bridge_grain
            or model_entry["time_dimension"] not in bridge_grain
        ):
            _error(errors, "R6", f"dimension missing from model or bridge grain: {model_entry['key']}")

        if (
            model_entry["calendar"] not in calendars
            or ("calendar" in semantic_model and semantic_model["calendar"] != model_entry["calendar"])
            or any(item["calendar"] not in calendars for item in manifest["scope"]["expected_entities"])
        ):
            _error(errors, "R7", f"calendar assignment mismatch: {model_entry['key']}")

        semantic_metric_map = {item["name"]: item for item in semantic_model.get("metrics", [])}
        for metric in model_entry["metrics"]:
            semantic_metric = semantic_metric_map.get(metric["name"])
            if (
                semantic_metric is None
                or "additivity" not in semantic_metric
                or semantic_metric.get("additivity") != metric["additivity"]
                or set(semantic_metric.get("non_additive_dimensions", []))
                != set(metric.get("non_additive_dimensions", []))
            ):
                _error(errors, "R8", f"additivity mismatch: {metric['name']}")

            if metric["multi_entity"] == "combine_results" and (
                metric["additivity"] != "additive"
                or entity_dimension in metric.get("non_additive_dimensions", [])
                or len(entity_calendars) != 1
            ):
                _error(errors, "R9", f"unsafe combine_results: {metric['name']}")

            currencies = {item["currency"] for item in manifest["scope"]["expected_entities"]}
            conversion = metric.get("currency_conversion")
            if metric["unit"] == "currency" and (
                (len(currencies) > 1 and conversion is None)
                or (conversion is None and currencies != {metric.get("currency")})
                or (conversion is not None and conversion["to"] != metric.get("currency"))
            ):
                _error(errors, "R10", f"currency mismatch: {metric['name']}")

        if manifest["build"]["path"] == "view":
            sql = (root / model_entry["view"]).read_text(encoding="utf-8")
            tree = parse_one(sql, read=manifest["build"]["input_dialect"])
            aliases: dict[str, str] = {}
            for table in tree.find_all(exp.Table):
                relation = ".".join(part for part in (table.catalog, table.db, table.name) if part)
                aliases[table.alias_or_name] = relation
            source = next((node for node in nodes.values() if node.get("type") == "source"), {})
            source_dates = {
                column["name"]: column.get("timezone")
                for column in source.get("columns", [])
                if column.get("type") == "date"
            }
            declared_dates = {
                (item["relation"], item["column"]): item["timezone"] for item in model_entry["date_columns"]
            }
            calendar_relations = {item["relation"] for item in manifest["calendars"]}
            joined_dates: set[tuple[str, str]] = set()
            for join in tree.find_all(exp.Join):
                condition = join.args.get("on")
                if condition is None:
                    continue
                for comparison in condition.walk():
                    if not isinstance(comparison, (exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE)):
                        continue
                    columns = list(comparison.find_all(exp.Column))
                    if len(columns) != 2:
                        continue
                    relations = [aliases.get(column.table, column.table) for column in columns]
                    if not any(relation in calendar_relations for relation in relations):
                        continue
                    for column, relation in zip(columns, relations, strict=True):
                        if relation not in calendar_relations and column.name in source_dates:
                            joined_dates.add((relation, column.name))
            temporal_column = next(
                (node.get("column") for node in nodes.values() if node.get("type") == "temporal"), None
            )
            for joined in joined_dates:
                if joined not in declared_dates:
                    _error(errors, "R11", f"joined date column is undeclared: {joined[0]}.{joined[1]}")
                elif joined[1] == temporal_column and declared_dates[joined] != source_dates.get(joined[1]):
                    _error(errors, "R11", f"date timezone mismatch: {joined[0]}.{joined[1]}")

    for target in manifest["targets"]:
        for key, verdict in target["capabilities"].items():
            try:
                actual = capability(target["target"], key).kind
            except KeyError:
                _error(errors, "R12", f"unknown capability: {target['target']}/{key}")
            else:
                if verdict != actual:
                    _error(errors, "R12", f"capability mismatch: {target['target']}/{key}")
    return errors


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
    _mutate_file(root, manifest, "kpi/revenu-net-d1.yaml", lambda d: d["graph"]["nodes"][-1]["measures"][0].__setitem__(1, "autre"))


def _r3_version(root, manifest):
    manifest["calendars"][0]["version"] = "2026.2"


def _r3_frozen_key(root, manifest):
    source = root / "kpi/revenu-net.yaml"
    relative = "kpi/revenu-net.yaml"
    manifest["provenance"]["definitions"][0]["path"] = relative
    manifest["provenance"]["definitions"][0]["sha256"] = _sha256(source)
    artifact = next(item for item in manifest["artifacts"] if item["role"] == "definition")
    artifact.update(path=relative, sha256=_sha256(source))


def _r4_grain(root, manifest):
    calendar = manifest["calendars"][0]
    calendar["requested_grain"] = "quarter"


def _r5_gap(root, manifest):
    manifest["calendars"][0]["periods"][1]["start"] = "2026-01-27"


def _r5_overlap(root, manifest):
    manifest["calendars"][0]["periods"][1]["start"] = "2026-01-25"


def _r6_bridge(root, manifest):
    _mutate_file(root, manifest, "bridge.yaml", lambda d: d["contract"]["grain"].remove("entite"))


def _r7_model(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0].__setitem__("calendar", "autre"))


def _r8_missing(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0]["metrics"][0].pop("additivity"))


def _r8_divergent(root, manifest):
    _mutate_file(root, manifest, "models/revenu_net.yaml", lambda d: d["models"][0]["metrics"][0].__setitem__("additivity", "non_additive"))


def _r9_semantics(root, manifest, include_dimension=False):
    metric = manifest["models"][0]["metrics"][0]
    metric["multi_entity"] = "combine_results"
    metric["additivity"] = "semi_additive"
    metric["non_additive_dimensions"] = ["entite" if include_dimension else "mois_fiscal"]
    def mutate(document):
        semantic = document["models"][0]["metrics"][0]
        semantic["additivity"] = "semi_additive"
        semantic["non_additive_dimensions"] = list(metric["non_additive_dimensions"])
    _mutate_file(root, manifest, "models/revenu_net.yaml", mutate)


def _r9_semi(root, manifest):
    _r9_semantics(root, manifest)


def _r9_entity_dimension(root, manifest):
    _r9_semantics(root, manifest, include_dimension=True)


def _r9_calendars(root, manifest):
    manifest["models"][0]["metrics"][0]["multi_entity"] = "combine_results"
    second = deepcopy(manifest["calendars"][0])
    second["key"] = "fiscal_sud"
    manifest["calendars"].append(second)
    manifest["scope"]["expected_entities"][1]["calendar"] = "fiscal_sud"


def _r10_currency(root, manifest):
    manifest["scope"]["expected_entities"][1]["currency"] = "SEK"


def _r11_missing(root, manifest):
    manifest["models"][0]["date_columns"] = [{"relation": "main.other", "column": "other_date", "timezone": "Europe/Paris"}]


def _r11_timezone(root, manifest):
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"


def _r12_verdict(root, manifest):
    next(item for item in manifest["targets"] if item["target"] == "fabric")["capabilities"]["calc:division"] = "supported"


def _r12_unknown(root, manifest):
    manifest["targets"][0]["capabilities"]["calc:unknown"] = "supported"


MUTATIONS = [
    pytest.param("R1", _r1_hash, id="R1-artifact-hash"),
    pytest.param("R1", _r1_missing_view, id="R1-view-missing-from-artifacts"),
    pytest.param("R2", _r2_version, id="R2-kpi-version"),
    pytest.param("R2", _r2_measure, id="R2-measure-name"),
    pytest.param("R3", _r3_version, id="R3-calendar-version"),
    pytest.param("R3", _r3_frozen_key, id="R3-frozen-hyphenated-calendar"),
    pytest.param("R4", _r4_grain, id="R4-requested-quarter"),
    pytest.param("R5", _r5_gap, id="R5-gap"),
    pytest.param("R5", _r5_overlap, id="R5-overlap"),
    pytest.param("R6", _r6_bridge, id="R6-entity-removed-from-bridge-grain"),
    pytest.param("R7", _r7_model, id="R7-semantic-calendar-divergent"),
    pytest.param("R8", _r8_missing, id="R8-semantic-additivity-missing"),
    pytest.param("R8", _r8_divergent, id="R8-semantic-additivity-divergent"),
    pytest.param("R9", _r9_semi, id="R9-combine-semi-additive"),
    pytest.param("R9", _r9_entity_dimension, id="R9-combine-entity-non-additive"),
    pytest.param("R9", _r9_calendars, id="R9-combine-different-calendars"),
    pytest.param("R10", _r10_currency, id="R10-mixed-currencies-without-conversion"),
    pytest.param("R11", _r11_missing, id="R11-date-column-missing"),
    pytest.param("R11", _r11_timezone, id="R11-timezone-divergent"),
    pytest.param("R12", _r12_verdict, id="R12-fabric-division-verdict"),
    pytest.param("R12", _r12_unknown, id="R12-unknown-capability"),
]


def test_export_fixture_passes():
    assert check_export(FIXTURE, _manifest()) == []


@pytest.mark.parametrize(("expected", "mutate"), MUTATIONS)
def test_cross_file_rule_mutations_are_isolated(tmp_path, expected, mutate):
    root = _copy_fixture(tmp_path)
    manifest = _manifest()
    mutate(root, manifest)
    errors = check_export(root, manifest)
    assert {rule for rule, _ in errors} == {expected}, errors


def test_mutation_sentinel_covers_every_rule():
    assert {item.values[0] for item in MUTATIONS} == RULE_IDS


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda m: m["provenance"]["components"].__setitem__("other", {"name": "x", "version": "1"}), id="closed-components"),
        pytest.param(lambda m: m["provenance"]["components"].pop("sql_parser"), id="sql-parser-required"),
        pytest.param(lambda m: m["models"][0]["metrics"][0].pop("additivity"), id="manifest-additivity-required"),
        pytest.param(lambda m: (m["models"][0]["metrics"][0].__setitem__("additivity", "semi_additive"), m["models"][0]["metrics"][0].pop("non_additive_dimensions", None)), id="semi-additive-dimensions-required"),
        pytest.param(lambda m: m["build"].pop("input_dialect"), id="view-input-dialect-required"),
        pytest.param(lambda m: m["models"][0].pop("completeness"), id="completeness-required"),
        pytest.param(lambda m: m["models"][0].__setitem__("calendar", ["fiscal_nordis"]), id="one-calendar-string"),
        pytest.param(lambda m: m["calendars"][0].__setitem__("key", "fiscal-nordis"), id="calendar-key-identifier"),
    ],
)
def test_schema_refusals(mutate):
    manifest = _manifest()
    mutate(manifest)
    with pytest.raises(jsonschema.ValidationError):
        check_export(FIXTURE, manifest)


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
    calendars = {item["key"]: item for item in manifest["calendars"]}
    actual = backend.connection.execute(
        "SELECT entite, mois_fiscal, date_debut, date_fin FROM main.periodes_fiscales ORDER BY entite, mois_fiscal"
    ).fetchall()
    for entity in manifest["scope"]["expected_entities"]:
        calendar = calendars[entity["calendar"]]
        expected = [
            (date.fromisoformat(period["value"]), date.fromisoformat(period["start"]), date.fromisoformat(period["end"]))
            for period in calendar["periods"]
            if period["grain"] == calendar["requested_grain"]
        ]
        observed = [(value, start, end - timedelta(days=1)) for key, value, start, end in actual if key == entity["id"]]
        assert observed == expected


def test_d1_definition_differs_only_by_calendar_key():
    original_path = FIXTURE / "kpi/revenu-net.yaml"
    d1_path = FIXTURE / "kpi/revenu-net-d1.yaml"
    original = _load(original_path)
    d1 = _load(d1_path)
    original["semantics"]["calendar"]["key"] = "fiscal_nordis"
    assert original == d1
    original_lines = original_path.read_text(encoding="utf-8").splitlines()
    d1_lines = d1_path.read_text(encoding="utf-8").splitlines()
    assert sum(left != right for left, right in zip(original_lines, d1_lines, strict=True)) == 1


def test_schema_ids_are_stable():
    assert _load(SCHEMA_PATH)["$id"] == "https://skifer.io/schemas/atlas-export/v1"
    semantic = _load(ROOT / "schemas/skifer-semantic-model.schema.json")
    assert semantic["$id"] == "https://skifer.io/schemas/semantic-model/v1"
