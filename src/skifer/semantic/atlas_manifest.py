"""Spark-free projection of the atlas-export/v1 fields used by semantic queries."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, time, timedelta, timezone
from fractions import Fraction
import json
from math import ceil
import operator
from pathlib import Path
import re

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from .calendar import CalendarDef, parse_iso_date

from .domain import ATLAS_DELIVERED_BY, METRIC_ADDITIVITY


@dataclass(frozen=True)
class AtlasEntity:
    id: str
    currency: str | None
    calendar: str


@dataclass(frozen=True)
class AtlasScope:
    entity_dimension: str
    expected_entities: tuple[AtlasEntity, ...]


@dataclass(frozen=True)
class AtlasMetric:
    name: str
    unit: str
    currency: str | None
    additivity: str | None
    non_additive_dimensions: tuple[str, ...]
    multi_entity: str
    conversion_to: str | None
    expr: str | None = None


@dataclass(frozen=True)
class AtlasCompleteness:
    time_dimension: str
    minimum_rows: int
    delay: timedelta
    calendar_key: str
    calendar_path: Path | None = None
    requested_grain: str | None = None


@dataclass(frozen=True)
class AtlasModel:
    key: str
    model: str
    metrics: tuple[AtlasMetric, ...]
    completeness: AtlasCompleteness | None = None


@dataclass(frozen=True)
class AtlasManifest:
    scope: AtlasScope
    models: tuple[AtlasModel, ...]


def valid_relative_path(value: object, *, allow_parent: bool = False) -> bool:
    if not isinstance(value, str) or re.search(r"[\\:\x00-\x1f]", value):
        return False
    forbidden = {"", "."} if allow_parent else {"", ".", ".."}
    return all(part not in forbidden for part in value.split("/"))


def manifest_link(model: dict) -> str:
    link = model["metadata"].get("atlas_manifest")
    if not valid_relative_path(link, allow_parent=True):
        raise ValueError(
            f"Model '{model.get('key') or model.get('name')}', R8: "
            "declare metadata.atlas_manifest as a relative path from the model file."
        )
    return link


def _object(value, field, required, optional=()):
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be an object")
    missing = set(required) - value.keys()
    if missing:
        raise ValueError(f"{field} requires {', '.join(sorted(missing))}")
    if value.keys() - set(required).union(optional):
        raise ValueError(f"{field} contains undeclared atlas-export/v1 fields")
    return value


def _items(value, field):
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field} must be a non-empty list")
    return value


def _string(value, field, pattern=None):
    if not isinstance(value, str) or (pattern and not re.fullmatch(pattern, value)):
        raise ValueError(f"invalid {field}")
    return value


def _choice(value, field, choices):
    if not isinstance(value, str) or value not in choices:
        raise ValueError(f"invalid {field}")
    return value


_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]*"
_CURRENCY = r"[A-Z]{3}"


def parse_scope(value) -> AtlasScope:
    scope = _object(value, "scope", ("entity_dimension", "expected_entities"), ("application",))
    entities = []
    for item in _items(scope["expected_entities"], "scope.expected_entities"):
        entity = _object(item, "expected entity", ("id", "calendar"), ("currency",))
        entities.append(AtlasEntity(
            _string(entity["id"], "entity id"),
            _string(entity["currency"], "entity currency", _CURRENCY) if "currency" in entity else None,
            _string(entity["calendar"], "entity calendar", _IDENTIFIER),
        ))
    return AtlasScope(_string(scope["entity_dimension"], "entity_dimension", _IDENTIFIER), tuple(entities))


def _parse_metric(value) -> AtlasMetric:
    name = _string(value.get("name") if isinstance(value, dict) else None, "metric name", _IDENTIFIER)
    field = f"metric '{name}'"
    expression = "expr" in value
    required = ("name", "unit", "multi_entity", "expr" if expression else "additivity")
    metric = _object(value, field, required,
                     ("currency", "currency_conversion", "non_additive_dimensions", "last_value"))
    unit = _choice(metric["unit"], f"{field} unit", ("currency", "count", "ratio", "quantity"))
    currency = None
    if "currency" in metric or unit == "currency":
        currency = _string(metric.get("currency"), f"{field} currency", _CURRENCY)
    additivity = None if expression else _choice(metric["additivity"], f"{field} additivity", METRIC_ADDITIVITY)
    if ("non_additive_dimensions" in metric) != (additivity == "semi_additive"):
        raise ValueError(f"{field}: declare non_additive_dimensions only and always for semi_additive")
    dimensions = ()
    if "non_additive_dimensions" in metric:
        dimensions = tuple(
            _string(dim, f"{field} non_additive_dimension", _IDENTIFIER)
            for dim in _items(metric["non_additive_dimensions"], f"{field} non_additive_dimensions")
        )
        if len(set(dimensions)) != len(dimensions):
            raise ValueError(f"{field}: duplicate non_additive_dimensions")
    mode = _choice(metric["multi_entity"], f"{field} multi_entity", ("combine_results", "union_rows"))
    to = None
    if "currency_conversion" in metric:
        conversion = _object(metric["currency_conversion"], f"{field} currency_conversion",
                             ("to", "rate_relation", "rate_date"))
        to = _string(conversion["to"], f"{field} conversion to", _CURRENCY)
        _string(conversion["rate_relation"], f"{field} rate_relation")
        _choice(conversion["rate_date"], f"{field} rate_date", ("period_end", "transaction_date"))
    if "last_value" in metric:
        # Cross-file agreement with the pipeline is checked by the export verifier (R14).
        last_value = _object(metric["last_value"], f"{field} last_value", ("relation", "order_by", "as_of"),
                             ("k", "direction"))
        k = last_value.get("k", 1)
        if type(k) is not int or k < 1:
            raise ValueError(f"{field} last_value k must be an integer >= 1")
        _choice(last_value.get("direction", "desc"), f"{field} last_value direction", ("desc", "asc"))
        _string(last_value["relation"], f"{field} last_value relation")
        _string(last_value["order_by"], f"{field} last_value order_by", _IDENTIFIER)
        _choice(last_value["as_of"], f"{field} last_value as_of", ("period_end",))
    return AtlasMetric(name, unit, currency, additivity, dimensions, mode, to, metric.get("expr"))


def _parse_completeness(entry, calendars, directory):
    block = _object(entry["completeness"], "completeness", ("denominator", "threshold", "delay"))
    denominator = _object(block["denominator"], "denominator", ("basis", "rows_per_entity_period"))
    _choice(denominator["basis"], "denominator basis", ("expected_entities_x_periods",))
    rows = denominator["rows_per_entity_period"]
    if type(rows) is not int or rows < 1:
        raise ValueError("rows_per_entity_period must be an integer >= 1")
    threshold = block["threshold"]
    if type(threshold) not in (int, float) or not 0 < threshold <= 1:
        raise ValueError("completeness threshold must be in (0, 1]")
    duration = re.fullmatch(r"P(?:([0-9]+)D)?(?:T([0-9]+)H)?", _string(block["delay"], "delay"))
    if not duration or not any(duration.groups()):
        raise ValueError("completeness delay requires ISO days or hours")
    try:
        delay = timedelta(days=int(duration[1] or 0), hours=int(duration[2] or 0))
    except OverflowError:
        raise ValueError("completeness delay is out of range") from None
    key = _string(entry.get("calendar"), "calendar key", _IDENTIFIER)
    spec = AtlasCompleteness(
        _string(entry.get("time_dimension"), "time_dimension", _IDENTIFIER),
        ceil(Fraction(str(threshold)) * rows), delay, key,
    )
    if calendars is None:  # standalone model entry, without the enclosing manifest
        return spec
    matches = [item for item in _items(calendars, "calendars") if isinstance(item, dict) and item.get("key") == key]
    if len(matches) != 1 or not valid_relative_path(matches[0].get("path")):
        raise ValueError("completeness requires a declared calendar path")
    calendar = matches[0]
    grain = calendar.get("requested_grain")
    if "requested_grain" in calendar:
        _choice(grain, "requested_grain", ("day", "week", "month", "quarter", "year"))
    return replace(spec, calendar_path=directory / calendar["path"], requested_grain=grain)


def parse_model_entry(value, *, calendars=None, directory=Path(".")) -> AtlasModel:
    entry = _object(value, "model", ("key", "model", "metrics"), (
        "kpi", "pipeline", "view", "relation", "time_dimension", "calendar", "date_columns", "completeness",
    ))
    if not valid_relative_path(entry["model"]):
        raise ValueError("models[].model must be a safe relative path")
    return AtlasModel(
        _string(entry["key"], "model key", _IDENTIFIER), entry["model"],
        tuple(_parse_metric(item) for item in _items(entry["metrics"], "model metrics")),
        _parse_completeness(entry, calendars, directory) if "completeness" in entry else None,
    )


def load_manifest(path: Path) -> AtlasManifest:
    try:
        with path.open(encoding="utf-8") as stream:
            value = yaml.safe_load(stream)
    except (OSError, yaml.YAMLError, RecursionError, ValueError):
        raise ValueError("R8: unreadable or malformed YAML") from None
    try:
        return _parse_manifest(value, path.parent)
    except ValueError as exc:
        raise ValueError(f"R8: {exc}") from None


def _parse_manifest(value, directory) -> AtlasManifest:
    manifest = _object(value, "manifest", ("format", "scope", "models"),
                       ("provenance", "artifacts", "build", "targets", "calendars"))
    if manifest["format"] != ATLAS_DELIVERED_BY:
        raise ValueError(f"expected format {ATLAS_DELIVERED_BY}")

    def model_calendars(entry):
        calendars = manifest.get("calendars")
        if (manifest.get("build") == {"path": "pipeline"} and isinstance(entry, dict) and entry.get("calendar") == "civil"
                and isinstance(calendars, list)):
            if any(not isinstance(item, dict) or item.get("key") == "civil" for item in calendars):
                raise ValueError("civil cannot declare a calendar artifact")
            return None
        return calendars or ()

    return AtlasManifest(
        parse_scope(manifest["scope"]),
        tuple(parse_model_entry(entry, calendars=model_calendars(entry), directory=directory)
              for entry in _items(manifest["models"], "models")),
    )


def multi_entity_errors(
    scope: AtlasScope, model: AtlasModel, *, manifest_models: tuple[AtlasModel, ...] = (),
) -> list[tuple[str, str]]:
    """R9 and R10, shared by the runtime and the full export contract checker."""
    calendars = {entity.calendar for entity in scope.expected_entities}
    currencies = {entity.currency for entity in scope.expected_entities}
    errors = []
    if None in currencies:
        # The scope is shared even when only one model is being loaded.
        missing = [entity.id for entity in scope.expected_entities if entity.currency is None]
        for entry in manifest_models or (model,):
            for metric in entry.metrics:
                if metric.unit == "currency":
                    errors.extend(
                        ("R10", f"missing currency for entity '{entity_id}': {metric.name}") for entity_id in missing
                    )
    for metric in model.metrics:
        if metric.multi_entity == "combine_results" and (
            metric.additivity == "non_additive"
            or scope.entity_dimension in metric.non_additive_dimensions
            or len(calendars) != 1
        ):
            errors.append(("R9", f"unsafe combine_results: {metric.name}"))
        if metric.unit == "currency" and None not in currencies and (
            (metric.conversion_to is None and currencies != {metric.currency})
            or (metric.conversion_to is not None and metric.conversion_to != metric.currency)
        ):
            errors.append(("R10", f"currency mismatch: {metric.name}"))
    return errors


def checked_entry(manifest: AtlasManifest, manifest_dir: Path, model: dict, key: str, file: Path) -> AtlasModel:
    entries = [entry for entry in manifest.models if entry.key == key]
    if (model.get("key") != key or len(entries) != 1
            or (manifest_dir / entries[0].model).resolve() != file):
        raise ValueError(f"R8: list model '{key}' with its matching key and file in the manifest")
    entry = entries[0]
    metrics = {}
    for metric in entry.metrics:
        if metric.name in metrics:
            raise ValueError(f"R8: declare manifest metric '{metric.name}' only once")
        metrics[metric.name] = metric
    model_metrics = model.get("metrics", [])
    if not isinstance(model_metrics, list):
        raise ValueError("R8: declare the model metrics as a list")
    for item in model_metrics:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            raise ValueError("R8: declare each model metric with its manifest name")
        name = item["name"]
        metric = metrics.pop(name, None)
        if metric is not None and (item.get("type") == "derived" or metric.expr is not None):
            if item.get("type") != "derived" or not metric.expr or metric.expr != item.get("expr"):
                raise ValueError(f"R16: derived expression mismatch for {name}")
        dimensions = item.get("non_additive_dimensions", [])
        if (metric is None or item.get("additivity") != metric.additivity
                or not isinstance(dimensions, list) or not all(isinstance(d, str) for d in dimensions)
                or set(dimensions) != set(metric.non_additive_dimensions)):
            raise ValueError(f"R8: align metric '{name}', its additivity and non_additive_dimensions in both files")
    if metrics:
        raise ValueError(f"R8: declare manifest metric '{next(iter(metrics))}' in the model")
    for rule, reason in multi_entity_errors(manifest.scope, entry, manifest_models=manifest.models):
        remedy = ("declare union_rows or align additivity and entity calendars" if rule == "R9"
                  else "declare each entity currency, then align currencies or declare a conversion to the metric currency")
        raise ValueError(f"{rule} {reason}; {remedy}")
    return entry


def _read_period_counts(store, certification):
    """Keep the private measurement local to this decision. Never quote a store error."""
    if not getattr(certification, "run_id", None):
        return {}, set(), False
    try:
        results = store.get_check_results(certification.run_id)
        check, = (r for r in results if r.check_type == "RowsPerEntityPeriodCheck")
        if check.status != "PASS" or check.run_id != certification.run_id:
            return {}, set(), False
        records = json.loads(check.actual_value)
    except Exception:
        return {}, set(), False
    if not isinstance(records, list):
        return {}, set(), False
    counts = {}
    periods = set()
    readable = bool(records)
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("period"), str):
            readable = False
            continue
        period = record["period"]
        periods.add(period)
        entity, rows = record.get("entity"), record.get("rows")
        if (not isinstance(entity, str) or type(rows) is not int or rows < 0
                or (entity, period) in counts):
            readable = False
            continue
        counts[entity, period] = rows
    return counts, periods, readable


def control_totals_for_run(store, promoted_run, expected_entities) -> dict[str, int]:
    """Sum the C1 matrix only if it covers the entire declared population."""
    counts, periods, readable = _read_period_counts(store, promoted_run)
    totals = dict.fromkeys(expected_entities, 0)
    if not readable or len(counts) != len(totals) * len(periods):
        raise ValueError("Certified entity-period counts unavailable.")
    for (entity, _), rows in counts.items():
        if entity not in totals:
            raise ValueError("Certified entity-period counts unavailable.")
        totals[entity] += rows
    return totals


def _members(predicate):
    value = predicate.get("value")
    return value if predicate.get("operator") == "in" and isinstance(value, list) else [value]


_COMPARISONS = {"gt": operator.gt, "gte": operator.ge, "lt": operator.lt, "lte": operator.le,
                "neq": operator.ne}


def _matches(value, filters, *, temporal=False):
    for predicate in filters:
        op = predicate.get("operator", "eq")
        members = _members(predicate)
        if op == "is_null":
            return False
        if temporal and op in {"eq", "in", *_COMPARISONS}:
            try:
                # A connector can coerce other literals to a date. Only narrow
                # on comparable ISO dates, so coercion cannot hide an open pair.
                parse_iso_date(value)
                for member in members:
                    parse_iso_date(member)
            except ValueError:
                continue
        if op in ("eq", "in") and value not in members:
            return False
        if op in _COMPARISONS and isinstance(members[0], str):
            if not _COMPARISONS[op](value, members[0]):
                return False
    return True


def _period_ends(calendar, grain):
    ends = {}
    if calendar and grain:
        for period in calendar.periods:
            if not calendar.grains or period.grain == grain:
                key = period.value if calendar.grains else period.start
                # Historical calendars can have several periods with the same start.
                ends[key] = period.end if key not in ends else None
    return ends


def _is_closed(value, ends, spec, zone, certified_at):
    if zone is None or not isinstance(certified_at, datetime) or certified_at.utcoffset() is None:
        return False
    try:
        day = parse_iso_date(value)
        end = ends.get(day) if spec.requested_grain else day
        if end is None:
            return False
        midnight = datetime.combine(end + timedelta(days=1), time.min, zone)
        return midnight.astimezone(timezone.utc) + spec.delay <= certified_at
    except (ValueError, OverflowError):
        return False


def incomplete_periods(spec: AtlasCompleteness, scope: AtlasScope, calendar: CalendarDef | None,
                       dimension_timezone, certification, store, entity_filters, time_filters):
    """Return only the affected keys and the model-wide verdict when no keys are known."""
    counts, periods, readable = _read_period_counts(store, certification)
    entities = [e.id for e in scope.expected_entities if _matches(e.id, entity_filters)]
    ends = _period_ends(calendar, spec.requested_grain)
    if not readable:
        for f in time_filters:
            if f.get("operator", "eq") in ("eq", "in"):
                periods.update(value for value in _members(f) if isinstance(value, str))
        if not periods and time_filters:
            periods.update(day.isoformat() for day in ends)
    try:
        zone = ZoneInfo((calendar and calendar.timezone) or dimension_timezone or "UTC")
    except (ZoneInfoNotFoundError, ValueError, TypeError):
        zone = None
    certified_at = getattr(certification, "certified_at", None)
    affected = []
    for value in periods:
        if not _matches(value, time_filters, temporal=True):
            continue
        closed = calendar is not None and _is_closed(value, ends, spec, zone, certified_at)
        for entity in entities:
            if not (readable and closed and counts.get((entity, value), 0) >= spec.minimum_rows):
                affected.append((entity, value))
    return (not readable or bool(affected)), affected
