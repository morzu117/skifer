"""Contract tests for the reconstructed ``atlas-export/v1`` fixture."""

from __future__ import annotations

from copy import deepcopy
from datetime import timedelta
import hashlib
from pathlib import Path
import shutil

import jsonschema
import pytest
from sqlglot import exp, parse_one
import yaml

from skifer.core.capability_matrix import capability
from skifer.core.ir import ParsedKeepRank
from skifer.semantic.atlas_manifest import multi_entity_errors, parse_model_entry, parse_scope, valid_relative_path
from skifer.semantic.calendar import parse_calendar

from tests.test_atlas_contract import atlas_runtime  # noqa: F401


ROOT = Path(__file__).parents[1]
FIXTURE = Path(__file__).parent / "fixtures/atlas"
SCHEMA_PATH = ROOT / "schemas/skifer-atlas-export.schema.json"
RULE_IDS = {f"R{number}" for number in range(1, 16)}
IDENTIFIER = __import__("re").compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _error(errors: list[tuple[str, str]], rule: str, message: str) -> None:
    errors.append((rule, message))


def _unique_index(errors, rule_label, items, key, *, normalize=lambda value: value):
    """Report duplicates, then retain the first occurrence for downstream checks."""
    result = {}
    for item in items:
        value = key(item)
        normalized = normalize(value)
        if normalized in result:
            _error(errors, "R13", f"duplicate {rule_label}: {value}")
        else:
            result[normalized] = item
    return result


def _check_last_value(errors, metric, model_entry, build_path, bridge):
    last_value = metric["last_value"]
    name = metric["name"]
    if build_path != "pipeline":
        _error(errors, "R14", f"{name}: last_value requires the pipeline build path")
        return
    try:
        rank = ParsedKeepRank.from_mapping(bridge.get("keep_rank"))
    except ValueError as exc:
        _error(errors, "R14", f"{name}: {exc}")
        return
    if rank.k != last_value.get("k", 1):
        _error(errors, "R14", f"{name}: last_value.k differs from keep_rank.k")
    if rank.order_by[0] != (last_value["order_by"], last_value.get("direction", "desc")):
        _error(errors, "R14", f"{name}: last_value order differs from the first keep_rank.order_by pair")
    if last_value["relation"] != model_entry["relation"]:
        _error(errors, "R14", f"{name}: last_value.relation differs from the model relation")


def check_export(root: Path, manifest: dict) -> list[tuple[str, str]]:
    """Validate one export without writing anything and return cross-file violations."""
    schema = _load(SCHEMA_PATH)
    jsonschema.Draft7Validator(schema).validate(manifest)
    errors: list[tuple[str, str]] = []

    artifacts = _unique_index(
        errors, "artifact path", manifest["artifacts"], lambda item: item["path"], normalize=str.casefold
    )
    declared_definitions = _unique_index(
        errors, "definition KPI", manifest["provenance"]["definitions"], lambda item: item["kpi"]
    )
    calendar_entries = _unique_index(errors, "calendar key", manifest["calendars"], lambda item: item["key"])
    models = _unique_index(errors, "model key", manifest["models"], lambda item: item["key"])
    entities = _unique_index(errors, "entity id", manifest["scope"]["expected_entities"], lambda item: item["id"])
    model_metrics = {}
    for model_entry in models.values():
        model_metrics[model_entry["key"]] = _unique_index(
            errors, f"metric name in {model_entry['key']}", model_entry["metrics"], lambda item: item["name"]
        )

    calendars = {}
    for key, entry in calendar_entries.items():
        try:
            calendar = parse_calendar(_load(root / entry["path"]))
        except (OSError, ValueError, yaml.YAMLError) as exc:
            _error(errors, "R5", str(exc))
            continue
        calendars[key] = calendar
        if calendar.key != key:
            _error(errors, "R3", f"calendar file key mismatch: {key} != {calendar.key}")

    # R1 deliberately checks only the first artifact for a path: R13 owns duplicates.
    for artifact in artifacts.values():
        path = artifact["path"]
        candidate = root / path
        if not candidate.is_file() or _sha256(candidate) != artifact["sha256"]:
            _error(errors, "R1", f"artifact hash mismatch: {path}")

    references: list[tuple[str, str]] = []
    references.extend((item["path"], "definition") for item in manifest["provenance"]["definitions"])
    references.extend((item["path"], "calendar") for item in manifest["calendars"])
    for model in manifest["models"]:
        references.extend(((model["model"], "semantic_model"), (model["pipeline"], "pipeline")))
        if "view" in model:
            references.append((model["view"], "view"))
        if ("view" in model) != (manifest["build"]["path"] == "view"):
            _error(errors, "R1", f"view presence does not match build path for {model['key']}")
    for path, role in references:
        artifact = artifacts.get(path.casefold())
        if artifact is None or artifact["role"] != role:
            _error(errors, "R1", f"{path} is not declared as {role}")

    definitions: dict[str, dict] = {}
    invalid_definitions: set[str] = set()
    for kpi, declared in declared_definitions.items():
        path = root / declared["path"]
        if not path.is_file() or _sha256(path) != declared["sha256"]:
            _error(errors, "R2", f"definition hash mismatch: {declared['path']}")
            invalid_definitions.add(kpi)
            continue
        definition = _load(path)
        definitions[kpi] = definition
        product = definition.get("data_product", {})
        if product.get("id") != kpi or product.get("version") != declared["version"]:
            _error(errors, "R2", f"definition identity mismatch: {declared['path']}")

    entity_dimension = manifest["scope"]["entity_dimension"]
    scope = parse_scope(manifest["scope"])

    for model_entry in models.values():
        model_document = _load(root / model_entry["model"])
        semantic_model = next(
            (item for item in model_document["models"] if item.get("key") == model_entry["key"]), None
        )
        if semantic_model is None:
            _error(errors, "R2", f"semantic model missing: {model_entry['key']}")
            continue
        definition = definitions.get(model_entry["kpi"])
        if model_entry["kpi"] not in declared_definitions:
            _error(errors, "R2", f"unknown definition KPI: {model_entry['kpi']}")
        definition_valid = definition is not None and model_entry["kpi"] not in invalid_definitions
        definition = definition or {}
        nodes = {item["id"]: item for item in definition.get("graph", {}).get("nodes", [])}
        output = nodes.get(definition.get("graph", {}).get("output"), {})
        manifest_metrics = list(model_metrics[model_entry["key"]])
        semantic_metrics = [item["name"] for item in semantic_model.get("metrics", [])]
        semantic_dimensions = [item["name"] for item in semantic_model.get("dimensions", [])]
        if semantic_model.get("metadata", {}).get("delivered_by") != "atlas-export/v1":
            _error(errors, "R8", f"Atlas delivery marker missing: {model_entry['key']}")
        else:
            link = semantic_model["metadata"].get("atlas_manifest")
            if (not valid_relative_path(link, allow_parent=True)
                    or ((root / model_entry["model"]).parent / link).resolve() != (root / "export.yaml").resolve()):
                _error(errors, "R8", f"Atlas manifest link mismatch: {model_entry['key']}")
        output_metrics = [item[1] for item in output.get("measures", [])]
        expected_dimensions = output.get("group_by")
        if (len(scope.expected_entities) == 1 and isinstance(expected_dimensions, list)
                and entity_dimension not in expected_dimensions):
            expected_dimensions = [*expected_dimensions, entity_dimension]
        if definition_valid and (
            output.get("type") != "aggregate"
            or output_metrics != manifest_metrics
            or output_metrics != semantic_metrics
            or expected_dimensions != semantic_dimensions
        ):
            _error(errors, "R2", f"aggregate output mismatch: {model_entry['key']}")

        calendar_entry = calendar_entries.get(model_entry["calendar"])
        calendar = calendars.get(model_entry["calendar"])
        calendar_known = calendar_entry is not None
        if not calendar_known or any(
            item["calendar"] not in calendar_entries for item in manifest["scope"]["expected_entities"]
        ):
            _error(errors, "R7", f"calendar assignment mismatch: {model_entry['key']}")
        elif "calendar" in semantic_model and semantic_model["calendar"] != model_entry["calendar"]:
            _error(errors, "R7", f"calendar assignment mismatch: {model_entry['key']}")

        if definition_valid and calendar is not None:
            calendar_ref = definition.get("semantics", {}).get("calendar", {})
            if (
                not IDENTIFIER.fullmatch(str(calendar_ref.get("key", "")))
                or calendar_ref.get("key") != model_entry["calendar"]
                or calendar_ref.get("version") != calendar.version
            ):
                _error(errors, "R3", f"named calendar mismatch: {model_entry['key']}")

        if definition_valid and calendar_entry is not None:
            requested = calendar_entry.get("requested_grain")
            temporal = next((node for node in nodes.values() if node.get("type") == "temporal"), None)
            if (requested is None) != (temporal is None):
                _error(errors, "R4", f"period request does not match the presence of a temporal node: {calendar_entry['key']}")
            elif temporal is not None and calendar is not None and (
                requested not in calendar.grains
                or not any(period.grain == requested for period in calendar.periods)
                or temporal.get("grain") != requested
            ):
                _error(errors, "R4", f"requested grain mismatch: {calendar.key}")

        bridge = _load(root / model_entry["pipeline"])
        if "completeness" in model_entry:
            expected_block = {
                "entity_column": entity_dimension,
                "period_column": model_entry["time_dimension"],
                "expected_entities": list(entities),
            }
            if bridge.get("contract", {}).get("completeness") != expected_block:
                _error(errors, "R15", f"bridge completeness differs from manifest: {model_entry['key']}")
        bridge_grain = bridge.get("contract", {}).get("grain", [])
        if (
            entity_dimension not in semantic_dimensions
            or model_entry["time_dimension"] not in semantic_dimensions
            or entity_dimension not in bridge_grain
            or model_entry["time_dimension"] not in bridge_grain
        ):
            _error(errors, "R6", f"dimension missing from model or bridge grain: {model_entry['key']}")

        semantic_metric_map = {item["name"]: item for item in semantic_model.get("metrics", [])}
        for metric in model_metrics[model_entry["key"]].values():
            if "last_value" in metric:
                _check_last_value(errors, metric, model_entry, manifest["build"]["path"], bridge)
            semantic_metric = semantic_metric_map.get(metric["name"])
            if (
                semantic_metric is None
                or "additivity" not in semantic_metric
                or semantic_metric.get("additivity") != metric["additivity"]
                or set(semantic_metric.get("non_additive_dimensions", []))
                != set(metric.get("non_additive_dimensions", []))
            ):
                _error(errors, "R8", f"additivity mismatch: {metric['name']}")

        # R13 owns duplicates; R9/R10 inspect the same first occurrences as R8.
        entry = parse_model_entry({**model_entry, "metrics": list(model_metrics[model_entry["key"]].values())})
        errors.extend(multi_entity_errors(scope, entry))

        if manifest["build"]["path"] == "view" and "view" in model_entry and definition_valid:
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
            calendar_relations = {item["relation"] for item in calendar_entries.values() if "relation" in item}
            joined_dates: set[tuple[str, str]] = set()
            calendar_aliases = {alias for alias, relation in aliases.items() if relation in calendar_relations}
            joined_calendar_aliases: set[str] = set()
            for join in tree.find_all(exp.Join):
                condition = join.args.get("on")
                joined_table = join.this if isinstance(join.this, exp.Table) else None
                joined_alias = joined_table.alias_or_name if joined_table is not None else ""
                involves_calendar = joined_alias in calendar_aliases or bool(
                    condition and any(column.table in calendar_aliases for column in condition.find_all(exp.Column))
                )
                if joined_alias in calendar_aliases and condition is not None:
                    joined_calendar_aliases.add(joined_alias)
                if involves_calendar and condition is None:
                    _error(errors, "R11", "calendar relation is not joined by JOIN ... ON")
                    continue
            if calendar_aliases - joined_calendar_aliases:
                _error(errors, "R11", "calendar relation is present without JOIN ... ON")
            for comparison in tree.walk():
                if not isinstance(comparison, (exp.EQ, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between)):
                    continue
                if isinstance(comparison, exp.Between):
                    candidates = [comparison.this, comparison.args["low"], comparison.args["high"]]
                else:
                    candidates = [comparison.this, comparison.expression]
                columns = [item for candidate in candidates for item in candidate.find_all(exp.Column)]
                relations = [aliases.get(column.table, column.table) for column in columns]
                if any(relation in calendar_relations for relation in relations):
                    if any(not column.table for column in columns):
                        _error(errors, "R11", "unqualified column in calendar comparison")
                    for column, relation in zip(columns, relations, strict=True):
                        if relation not in calendar_relations and column.name in source_dates:
                            joined_dates.add((relation, column.name))
            for joined in joined_dates:
                if joined not in declared_dates:
                    _error(errors, "R11", f"joined date column is undeclared: {joined[0]}.{joined[1]}")
                elif source_dates.get(joined[1]) is None:
                    _error(errors, "R11", f"definition timezone is missing: {joined[0]}.{joined[1]}")
                elif declared_dates[joined] != source_dates[joined[1]]:
                    _error(errors, "R11", f"date timezone mismatch: {joined[0]}.{joined[1]}")
                elif calendar is not None and declared_dates[joined] != calendar.timezone:
                    _error(errors, "R11", f"calendar timezone mismatch: {joined[0]}.{joined[1]}")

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


def _r2_definition_hash(root, manifest):
    payload = (root / "kpi/revenu-net-d1.yaml").read_text(encoding="utf-8")
    (root / "kpi/revenu-net-d1.yaml").write_text(payload + "\n", encoding="utf-8")
    digest = _sha256(root / "kpi/revenu-net-d1.yaml")
    next(item for item in manifest["artifacts"] if item["role"] == "definition")["sha256"] = digest


def _r2_unknown_kpi(root, manifest):
    manifest["models"][0]["kpi"] = "inconnu"


def _remove_entity_from_group_by(root, manifest):
    def mutate(document):
        graph = document["graph"]
        output = next(node for node in graph["nodes"] if node["id"] == graph["output"])
        output["group_by"].remove(manifest["scope"]["entity_dimension"])
    _mutate_file(root, manifest, "kpi/revenu-net-d1.yaml", mutate)


def _r3_version(root, manifest):
    _mutate_file(
        root,
        manifest,
        manifest["calendars"][0]["path"],
        lambda calendar: calendar.__setitem__("version", "2026.2"),
    )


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


def _remove_period_request(manifest):
    calendar = manifest["calendars"][0]
    del calendar["requested_grain"], calendar["relation"]


def _compute_month_without_period(root, manifest):
    def mutate(document):
        node = next(node for node in document["graph"]["nodes"] if node["type"] == "temporal")
        node.update(type="compute", column=node.pop("target"), column_type="date",
                    expr="CAST(DATE_TRUNC('month', date_facture) AS DATE)")
        del node["operation"], node["grain"]
    _mutate_file(root, manifest, "kpi/revenu-net-d1.yaml", mutate)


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
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"


def _r11_calendar_timezone(root, manifest):
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"
    def mutate(document):
        source = next(node for node in document["graph"]["nodes"] if node["type"] == "source")
        next(column for column in source["columns"] if column["name"] == "date_facture")["timezone"] = "UTC"
    _mutate_file(root, manifest, "kpi/revenu-net-d1.yaml", mutate)


def _rewrite_view(root, manifest, replace):
    path = root / "views/revenu_net.sql"
    old = path.read_text(encoding="utf-8")
    new = replace(old)
    assert new != old
    path.write_text(new, encoding="utf-8")
    _refresh_artifact(manifest, root, "views/revenu_net.sql")


def _between_sql(sql):
    return sql.replace(
        "f.date_facture >= p.date_debut\n AND f.date_facture < p.date_fin",
        "f.date_facture BETWEEN p.date_debut AND p.date_fin",
    )


def _r11_between_undeclared(root, manifest):
    _rewrite_view(root, manifest, _between_sql)
    manifest["models"][0]["date_columns"][0]["timezone"] = "UTC"


def _where_sql(sql):
    return sql.replace(
        "ON f.entite = p.entite\n AND f.date_facture >= p.date_debut\n AND f.date_facture < p.date_fin\nWHERE f.statut = 'validée'",
        "ON f.entite = p.entite\nWHERE f.date_facture >= p.date_debut\n AND f.date_facture < p.date_fin\n AND f.statut = 'validée'",
    )


def _r11_date_comparison_in_where(root, manifest):
    _rewrite_view(root, manifest, _where_sql)
    manifest["models"][0]["date_columns"] = [
        {"relation": "main.other", "column": "other_date", "timezone": "Europe/Paris"}
    ]


def _r11_unqualified(root, manifest):
    _rewrite_view(root, manifest, lambda sql: sql.replace("f.date_facture >=", "date_facture >="))


def _r11_implicit(root, manifest):
    def replace(sql):
        return sql.replace(
            "JOIN main.periodes_fiscales AS p\n  ON f.entite = p.entite\n AND f.date_facture >= p.date_debut\n AND f.date_facture < p.date_fin\nWHERE f.statut = 'validée'",
            ", main.periodes_fiscales AS p\nWHERE f.entite = p.entite\n AND f.date_facture >= p.date_debut\n AND f.date_facture < p.date_fin\n AND f.statut = 'validée'",
        )
    _rewrite_view(root, manifest, replace)


def _r11_definition_timezone_missing(root, manifest):
    def mutate(document):
        source = next(node for node in document["graph"]["nodes"] if node["type"] == "source")
        next(column for column in source["columns"] if column["name"] == "date_facture").pop("timezone")
    _mutate_file(root, manifest, "kpi/revenu-net-d1.yaml", mutate)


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
    next(item for item in manifest["targets"] if item["target"] == "fabric")["capabilities"]["calc:division"] = "supported"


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


MUTATIONS = [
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
    pytest.param("R12", _r12_verdict, id="R12-fabric-division-verdict"),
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
        return (sql.replace("SELECT p.mois_fiscal, f.entite,", "SELECT p.mois_fiscal, 'A' AS entite,")
                .replace("WHERE f.statut", "WHERE f.entite = 'A' AND f.statut")
                .replace("GROUP BY p.mois_fiscal, f.entite", "GROUP BY p.mois_fiscal"))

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
    _rewrite_view(root, manifest, _between_sql)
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
