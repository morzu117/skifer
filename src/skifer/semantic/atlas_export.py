"""Cross-file checks for an atlas-export/v1 directory."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from importlib.resources import files
import json
from pathlib import Path
import re

import yaml

from skifer.core.calendar import refuse_civil_override
from skifer.core.capability_matrix import capability
from skifer.core.connector import execution_engine_version
from skifer.core.dialect import TARGETS
from skifer.core.ir import ParsedKeepRank
from skifer.semantic.atlas_manifest import multi_entity_errors, parse_model_entry, parse_scope, valid_relative_path
from skifer.semantic.calendar import parse_calendar

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def export_file(root: Path, relative: str) -> Path:
    """Confine file reads to the export, including paths through symlinks."""
    path = root / relative
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"Path outside export directory: {relative}")
    return path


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


def _derived_output(nodes, output, definitions, model_entry, bridge, errors):
    """Trace aggregate inputs of a metric_op only along its declared edges."""
    pending = [output.get("id")]
    seen = set()
    grains = []
    names = []
    expressions = {}
    while pending:
        node_id = pending.pop()
        if node_id in seen:
            continue
        seen.add(node_id)
        node = nodes.get(node_id, {})
        kind = node.get("type")
        if kind == "kpi_ref":
            upstream = definitions.get(node.get("kpi"), {})
            version = node.get("version")
            required = f"{version}.0.0" if isinstance(version, int) else version
            sources = [t for t in bridge.get("tables", []) if t.get("depends_on") == {
                "data_product": node.get("kpi"), "version": required,
            }]
            if not sources:
                _error(errors, "R2", f"missing certified source for KPI reference: {node.get('kpi')}")
                continue
            graph = upstream.get("graph", {})
            target = next((n for n in graph.get("nodes", []) if n["id"] == graph.get("output")), {})
            if target.get("type") != "aggregate" or upstream.get("data_product", {}).get("version") != node.get("version"):
                _error(errors, "R2", f"unresolved KPI reference: {node.get('kpi')}")
                continue
            node, kind = target, "aggregate"
        if kind == "aggregate":
            grains.append(node.get("group_by"))
            names.extend(measure[1] for measure in node.get("measures", []))
            continue
        if kind == "metric_op":
            if node.get("order") != "aggregate_first":
                _error(errors, "R16", f"metric_op requires aggregate_first: {node_id}")
            for metric in node.get("metrics", []):
                name = metric.get("name")
                if name in expressions:
                    _error(errors, "R16", f"duplicate derived graph metric: {name}")
                expressions[name] = metric.get("expr")
        elif kind != "join":
            _error(errors, "R2", f"expected aggregated input for metric_op: {node_id}")
            continue
        inputs = node.get("inputs") or []
        pending.extend(inputs.values() if isinstance(inputs, dict) else inputs)
    declared = {m["name"]: m["expr"] for m in model_entry["metrics"] if "expr" in m}
    if not expressions or declared != expressions:
        _error(errors, "R16", f"derived graph output mismatch: {model_entry['key']}")
    grain = grains[0] if grains and all(g == grains[0] for g in grains) else None
    return names + list(expressions), grain


def check_export(root: Path, manifest: dict) -> list[tuple[str, str]]:
    """Validate one export without writing anything and return cross-file violations."""
    import jsonschema

    schema = json.loads(files(__package__).joinpath("skifer-atlas-export.schema.json").read_text(encoding="utf-8"))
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

    pipeline_build = manifest["build"]["path"] == "pipeline"
    calendars = {}
    for key, entry in calendar_entries.items():
        if pipeline_build and key == "civil":
            _error(errors, "R3", "civil is built in and cannot declare a calendar artifact")
            continue
        try:
            calendar = parse_calendar(_load(export_file(root, entry["path"])))
        except (OSError, ValueError, yaml.YAMLError) as exc:
            _error(errors, "R5", str(exc))
            continue
        calendars[key] = calendar
        if calendar.key != key:
            _error(errors, "R3", f"calendar file key mismatch: {key} != {calendar.key}")

    # R1 deliberately checks only the first artifact for a path: R13 owns duplicates.
    for artifact in artifacts.values():
        path = artifact["path"]
        candidate = export_file(root, path)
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
        path = export_file(root, declared["path"])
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
        model_document = _load(export_file(root, model_entry["model"]))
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
        bridge = _load(export_file(root, model_entry["pipeline"]))
        derived_output = output.get("type") == "metric_op"
        if derived_output:
            output_metrics, expected_dimensions = _derived_output(nodes, output, definitions, model_entry, bridge, errors)
        elif any("expr" in m for m in model_entry["metrics"]):
            _error(errors, "R16", f"derived metrics require a metric_op graph output: {model_entry['key']}")
        if (len(scope.expected_entities) == 1 and isinstance(expected_dimensions, list)
                and entity_dimension not in expected_dimensions):
            expected_dimensions = [*expected_dimensions, entity_dimension]
        if definition_valid and (
            (output.get("type") != "aggregate" and not derived_output)
            or (set(output_metrics) != set(manifest_metrics) if derived_output else output_metrics != manifest_metrics)
            or manifest_metrics != semantic_metrics
            or expected_dimensions != semantic_dimensions
        ):
            _error(errors, "R2", f"aggregate output mismatch: {model_entry['key']}")

        calendar_entry = calendar_entries.get(model_entry["calendar"])
        calendar = calendars.get(model_entry["calendar"])
        civil = pipeline_build and model_entry["calendar"] == "civil"
        calendar_known = civil or calendar_entry is not None
        if not calendar_known or any(
            item["calendar"] not in calendar_entries and not (pipeline_build and item["calendar"] == "civil")
            for item in manifest["scope"]["expected_entities"]
        ):
            _error(errors, "R7", f"calendar assignment mismatch: {model_entry['key']}")
        elif "calendar" in semantic_model and semantic_model["calendar"] != model_entry["calendar"]:
            _error(errors, "R7", f"calendar assignment mismatch: {model_entry['key']}")

        if civil and definition_valid:
            if definition.get("semantics", {}).get("calendar") != {"key": "civil"}:
                _error(errors, "R3", f"expected unversioned civil calendar: {model_entry['key']}")
            try:
                refuse_civil_override((root / model_entry["pipeline"]).parent)
            except ValueError as exc:
                _error(errors, "R3", str(exc))
            for node in nodes.values():
                if node.get("type") == "temporal" and node.get("operation") == "period":
                    expected = {key: node.get(key) for key in ("column", "grain", "target")}
                    periods = bridge.get("calendar_period")
                    if not isinstance(periods, list) or {**expected, "calendar": "civil"} not in periods:
                        _error(errors, "R4", f"civil period does not match the pipeline: {model_entry['key']}")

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
            semantic_metric = semantic_metric_map.get(metric["name"]) or {}
            if "expr" in metric or semantic_metric.get("type") == "derived":
                from .derived import definitions as derived_definitions
                try:
                    if (semantic_metric.get("type") != "derived" or not metric.get("expr")
                            or semantic_metric.get("expr") != metric["expr"]):
                        raise ValueError("manifest and semantic expression differ")
                    derived_definitions(semantic_model["metrics"])
                except (ValueError, RecursionError) as exc:
                    _error(errors, "R16", f"{metric['name']}: {exc}")
                continue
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
            from sqlglot import exp, parse_one

            sql = export_file(root, model_entry["view"]).read_text(encoding="utf-8")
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


@dataclass(frozen=True)
class AtlasExporter:
    name: str
    version: str

    def __post_init__(self):
        if not all(isinstance(value, str) and value.strip() for value in (self.name, self.version)):
            raise ValueError("Invalid certified Atlas exporter.")


@dataclass(frozen=True)
class AtlasProvenance:
    digest: str
    level: str
    target: str
    atlas_commit: str
    exporter: AtlasExporter
    definitions: tuple[tuple[str, int | str, str, str], ...]
    artifacts: tuple[tuple[str, str, str], ...]
    engine_version: str

    def __post_init__(self):
        if (not re.fullmatch(r"sha256:v1:[0-9a-f]{64}", self.digest)
                or self.level not in ("pipeline", "view") or self.target not in TARGETS
                or not re.fullmatch(r"[a-f0-9]{40}", self.atlas_commit)
                or not isinstance(self.exporter, AtlasExporter)
                or not isinstance(self.engine_version, str) or not self.engine_version.strip()):
            raise ValueError("Invalid certified Atlas provenance.")

        roles = {"view", "semantic_model", "pipeline", "definition", "calendar"}
        by_path = {}
        for path, role, digest in self.artifacts:
            if (not valid_relative_path(path) or path.casefold() in by_path
                    or role not in roles or not re.fullmatch(r"[0-9a-f]{64}", digest)):
                raise ValueError("Invalid certified Atlas artifact.")
            by_path[path.casefold()] = (role, digest)

        kpis = set()
        for kpi, version, digest, path in self.definitions:
            if (not isinstance(kpi, str) or not kpi.strip() or kpi in kpis
                    or not (type(version) is int or isinstance(version, str) and version.strip())
                    or not valid_relative_path(path) or by_path.get(path.casefold()) != ("definition", digest)):
                raise ValueError("Invalid certified Atlas definition.")
            kpis.add(kpi)
        if (not kpis or self.definitions != tuple(sorted(self.definitions))
                or self.artifacts != tuple(sorted(self.artifacts))):
            raise ValueError("Expected non-empty, sorted certified Atlas definitions and artifacts.")

    @classmethod
    def from_record(cls, *, exporter, definitions, artifacts, **fields):
        """Decode the closed JSON representation written in the contract definition."""
        def rows(items):
            if not isinstance(items, list) or not all(isinstance(item, list) for item in items):
                raise ValueError("Expected certified Atlas records as JSON arrays.")
            return tuple(tuple(item) for item in items)

        return cls(exporter=AtlasExporter(**exporter), definitions=rows(definitions),
                   artifacts=rows(artifacts), **fields)


def export_provenance(manifest_path, connector, target, product_version, *,
                      pipeline=None, loaded_hash=None, model_key=None, model_file=None):
    """Bind the current export bytes and engine to the file which identifies the model."""
    root = manifest_path.parent
    try:
        manifest = _load(manifest_path)
        if manifest["format"] != "atlas-export/v1":
            raise ValueError("Expected atlas-export/v1")
        entries = manifest["models"]
        if pipeline is not None:
            if not any(entry["pipeline"] == pipeline for entry in entries):
                raise ValueError(f"No Atlas model cites pipeline {pipeline}")
        else:
            entry, = (entry for entry in entries if entry["key"] == model_key)
            if export_file(root, entry["model"]).resolve() != model_file:
                raise ValueError(f"Atlas manifest does not cite model file for {model_key}")
            pipeline = entry["pipeline"]

        artifacts = {}
        calendars = {}
        for item in manifest["artifacts"]:
            path, role, digest = item["path"], item["role"], item["sha256"]
            if not valid_relative_path(path) or path in artifacts:
                raise ValueError(f"Invalid or duplicate Atlas artifact path: {path}")
            content = export_file(root, path).read_bytes()
            if hashlib.sha256(content).hexdigest() != digest:
                raise ValueError(f"Atlas artifact hash mismatch: {path}")
            artifacts[path] = {"path": path, "role": role, "sha256": digest}
            if role == "calendar":
                calendar = parse_calendar(yaml.safe_load(content))
                calendars[path] = (calendar.key, calendar.version, digest)

        artifact = artifacts.get(pipeline)
        if artifact is None or artifact["role"] != "pipeline":
            raise ValueError(f"Missing Atlas pipeline artifact: {pipeline}")
        if loaded_hash is not None and artifact["sha256"] != loaded_hash:
            raise ValueError(f"Atlas pipeline hash differs from loaded file: {pipeline}")
        calendar_ids = []
        for declaration in manifest["calendars"]:
            key, version, digest = calendars[declaration["path"]]
            if key != declaration["key"]:
                raise ValueError(f"Atlas calendar key mismatch: {key}")
            calendar_ids.append((key, version, digest))

        provenance = manifest["provenance"]
        components = provenance["components"]
        if set(components) != {"sql_engine", "sql_parser"}:
            raise ValueError("Expected Atlas sql_engine and sql_parser components")
        for component in components.values():
            if not all(isinstance(component[k], str) and component[k] for k in ("name", "version")):
                raise ValueError("Unreadable Atlas component version")
        payload = {
            "format": manifest["format"], "product_version": product_version,
            "atlas_commit": provenance["atlas_commit"], "exporter": provenance["exporter"],
            "definitions": sorted(provenance["definitions"], key=lambda item: item["path"]),
            "components": components, "engine_version": execution_engine_version(connector),
            "artifacts": [artifacts[path] for path in sorted(artifacts)],
            "calendars": sorted(calendar_ids), "build": manifest["build"], "target": target,
        }
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return AtlasProvenance(
            digest="sha256:v1:" + hashlib.sha256(canonical.encode()).hexdigest(),
            level=payload["build"]["path"], target=target, atlas_commit=payload["atlas_commit"],
            exporter=AtlasExporter(**payload["exporter"]), engine_version=payload["engine_version"],
            definitions=tuple(sorted((d["kpi"], d["version"], d["sha256"], d["path"])
                                     for d in payload["definitions"])),
            artifacts=tuple((a["path"], a["role"], a["sha256"]) for a in payload["artifacts"]),
        )
    except (OSError, KeyError, TypeError, yaml.YAMLError, RecursionError) as exc:
        raise ValueError(f"Unreadable Atlas provenance in {manifest_path.name}: {exc}") from exc


@dataclass(frozen=True)
class CompiledKPI:
    model_key: str
    join_checks: tuple[str, ...]
    bridge_sql: str
    kpi_sql: str
    view_sql: str | None


@dataclass(frozen=True)
class CompiledExport:
    target: str
    construction: str
    models: tuple[CompiledKPI, ...]
    skifer_version: str
    sqlglot_version: str


class _DeliveredCatalog:
    """Only the delivered model and its validated Atlas binding are visible to the planner."""

    def __init__(self, model, entry, scope):
        self._catalog = {entry.key: model}
        self._bindings = {entry.key: (entry, scope)}

    def _get_model(self, key):
        return self._catalog[key]

    get_model_summary = _get_model

    def _atlas_model_entry(self, key):
        return self._bindings[key]


def _over_bridge(semantic_sql, bridge_sql, target):
    """Bind the resolver's single FROM to the compiled query, preserving rendered literals."""
    from sqlglot import Dialect, exp, parse_one
    from sqlglot.tokens import TokenType

    outer = parse_one(semantic_sql, read=target)
    source = outer.args["from_"].this
    if not isinstance(source, exp.Table) or source.name != "_atlas_bridge":
        raise ValueError("Expected the delivered model as the KPI query source")
    # The splice below replaces one identifier by position: it is only sound for a
    # single, unaliased reference to the delivered model.
    references = [table for table in outer.find_all(exp.Table) if table.name == "_atlas_bridge"]
    if len(references) != 1 or source.alias:
        raise ValueError("Expected exactly one unaliased reference to the delivered model")
    identifier = source.this.meta
    # Keep WITH at statement level: Fabric cannot use it inside a derived table.
    # Work with token offsets so neither already-rendered SELECT is transpiled again.
    depth = 0
    for token in Dialect.get_or_raise(target).tokenize(bridge_sql):
        if token.token_type == TokenType.SELECT and depth == 0:
            body = bridge_sql[token.start:]
            relation = f"({body}) AS _atlas_bridge"
            assembled = (bridge_sql[:token.start] + semantic_sql[:identifier["start"]] + relation
                         + semantic_sql[identifier["end"] + 1:])
            # Validate the assembled statement without rendering it again.
            check = parse_one(assembled, read=target)
            if sum(1 for table in check.find_all(exp.Table) if table.name == "_atlas_bridge"):
                raise ValueError("The delivered model reference was not bound to the compiled bridge")
            return assembled
        if token.token_type == TokenType.L_PAREN:
            depth += 1
        elif token.token_type == TokenType.R_PAREN:
            depth -= 1
    raise ValueError("Expected a compiled bridge SELECT")


def compile_export(export_dir: str | Path, target: str) -> CompiledExport:
    """Compile every delivered KPI to its graph output grain, without a connection.

    Execute each join check and require a single zero count before using kpi_sql.
    On the view path, view_sql is the original artifact in its declared dialect.
    """
    from importlib.metadata import version

    from skifer.core.ir import parse_to_ir
    from skifer.core.schema_loader import load_schema
    from skifer.core.sql_compiler import compile_join_checks, compile_select
    from skifer.semantic.atlas_manifest import checked_entry, load_manifest
    from skifer.semantic.planner import SemanticPlanner
    from skifer.semantic.resolver import QueryResolver, SemanticQuery

    root = Path(export_dir)
    manifest_path = export_file(root, "export.yaml")
    manifest = _load(manifest_path)
    violations = check_export(root, manifest)
    if violations:
        raise ValueError("\n".join(f"{rule}: {reason}" for rule, reason in violations))
    if target not in TARGETS:
        raise ValueError(f"Unknown Atlas compilation target {target!r}; expected one of {TARGETS}")
    build = manifest["build"]
    if build["path"] == "view" and target != build["input_dialect"]:
        raise ValueError(f"Delivered view requires {build['input_dialect']!r}, requested {target!r}")

    binding = load_manifest(manifest_path)
    compiled = []
    for item in manifest["models"]:
        key = item["key"]
        model_file = export_file(root, item["model"])
        model, = (m for m in _load(model_file)["models"] if m.get("key") == key)
        entry = checked_entry(binding, root, model, key, model_file.resolve())
        planner = SemanticPlanner(_DeliveredCatalog(model, entry, binding.scope))
        # R2 binds the ordered dimensions to the graph output (including its entity).
        query = SemanticQuery(key, metrics=[m["name"] for m in model["metrics"]],
                              group_by=[d["name"] for d in model["dimensions"]])
        resolved = QueryResolver(planner, dialect=target).resolve(query, {**model, "table": "_atlas_bridge"}, None)

        pipeline = export_file(root, item["pipeline"])
        raw = _load(pipeline)
        if raw.get("partials"):
            raise ValueError(f"{key}: partials cannot be compiled to SQL")
        for period in raw.get("calendar_period", []):
            if build["path"] == "pipeline" and period["calendar"] == "civil":
                continue
            calendar = pipeline.parent / "calendars" / f"{period['calendar']}.yaml"
            if not any(calendar.resolve() == export_file(root, c["path"]).resolve()
                       and c["key"] == period["calendar"] for c in manifest["calendars"]):
                raise ValueError(f"{key}: calendar_period requires a declared calendar artifact")
        parsed = parse_to_ir(load_schema(pipeline, allow_raw_sql=False))
        bridge_sql = compile_select(parsed, dialect=target, allow_raw_sql=False)
        checks = compile_join_checks(parsed, dialect=target, allow_raw_sql=False)
        view_sql = (export_file(root, item["view"]).read_bytes().decode("utf-8")
                    if build["path"] == "view" else None)
        compiled.append(CompiledKPI(key, tuple(sql for _, _, sql in checks), bridge_sql,
                                    _over_bridge(resolved.full_sql, bridge_sql, target), view_sql))
    return CompiledExport(target, build["path"], tuple(compiled), version("skifer"), version("sqlglot"))
