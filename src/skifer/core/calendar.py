"""Versioned, declarative semantic calendar definitions."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
import difflib
from pathlib import Path
import re
from typing import Any


_SAFE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TIMEZONE = re.compile(r"^[A-Za-z_][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+)*$")
_GRAINS = frozenset({"day", "week", "month", "quarter", "year"})


@dataclass(frozen=True)
class PeriodDef:
    """One inclusive named period in a versioned calendar."""

    name: str
    start: date
    end: date
    grain: str | None = None
    value: date | None = None


@dataclass(frozen=True)
class CalendarDef:
    """A named and versioned collection of deterministic periods."""

    key: str
    version: str
    periods: tuple[PeriodDef, ...]
    grains: tuple[str, ...] = ()
    timezone: str | None = None


def parse_iso_date(value: Any, label: str = "date") -> date:
    """Parse a strict YYYY-MM-DD string or fail closed."""
    if not isinstance(value, str) or _ISO_DATE.fullmatch(value) is None:
        raise ValueError(f"Invalid {label} {value!r}; expected YYYY-MM-DD.")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"Invalid {label} {value!r}; expected a real ISO date.") from exc


def parse_calendar(payload: Any) -> CalendarDef:
    """Parse and validate one standalone calendar YAML payload."""
    if not isinstance(payload, dict):
        raise ValueError("Calendar definition must be a mapping.")

    key = payload.get("key")
    if not isinstance(key, str) or _SAFE_IDENTIFIER.fullmatch(key) is None:
        raise ValueError("Calendar key must be a non-empty SQL-safe identifier.")

    version = payload.get("version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError(f"Calendar '{key}' version must be a non-empty string.")

    raw_grains = payload.get("grains")
    declared_grains = raw_grains is not None
    if declared_grains:
        if (
            not isinstance(raw_grains, list)
            or not raw_grains
            or any(not isinstance(grain, str) or grain not in _GRAINS for grain in raw_grains)
            or len(raw_grains) != len(set(raw_grains))
        ):
            raise ValueError(
                f"Calendar '{key}' grains must be a non-empty duplicate-free list using "
                f"{sorted(_GRAINS)}."
            )
        grains = tuple(raw_grains)
        timezone = payload.get("timezone")
        if not isinstance(timezone, str) or _TIMEZONE.fullmatch(timezone) is None:
            raise ValueError(
                f"Calendar '{key}' with declared grains requires timezone matching "
                "the IANA-style timezone pattern."
            )
    else:
        grains = ()
        # Historical calendars remain deliberately permissive: these keys were
        # ignored before declared grains existed and must keep being ignored.
        timezone = None

    raw_periods = payload.get("periods")
    if not isinstance(raw_periods, list) or not raw_periods:
        raise ValueError(f"Calendar '{key}' periods must be a non-empty list of mappings.")

    periods: list[PeriodDef] = []
    seen: set[str] = set()
    for index, raw_period in enumerate(raw_periods):
        if not isinstance(raw_period, dict):
            raise ValueError(
                f"Calendar '{key}' period #{index} must be a mapping, got "
                f"{type(raw_period).__name__}."
            )
        name = raw_period.get("name")
        if not isinstance(name, str) or _SAFE_IDENTIFIER.fullmatch(name) is None:
            raise ValueError(
                f"Calendar '{key}' period #{index} name must be a non-empty "
                "SQL-safe identifier."
            )
        if name in seen:
            raise ValueError(f"Calendar '{key}' has duplicate period name '{name}'.")
        seen.add(name)

        start = parse_iso_date(raw_period.get("start"), f"start date for period '{name}'")
        end = parse_iso_date(raw_period.get("end"), f"end date for period '{name}'")
        if start > end:
            raise ValueError(
                f"Calendar '{key}' period '{name}' has start after end."
            )
        grain = raw_period.get("grain")
        raw_value = raw_period.get("value")
        if declared_grains:
            if grain not in grains:
                raise ValueError(
                    f"Calendar '{key}' period '{name}' grain {grain!r} must be one of "
                    f"the declared grains {list(grains)}."
                )
            if raw_value is None:
                raise ValueError(
                    f"Calendar '{key}' period '{name}' requires value because grains "
                    "are declared."
                )
            value = parse_iso_date(raw_value, f"value for period '{name}'")
        else:
            grain = None
            value = None
        periods.append(
            PeriodDef(name=name, start=start, end=end, grain=grain, value=value)
        )

    if declared_grains:
        for grain in grains:
            grain_periods = sorted(
                (period for period in periods if period.grain == grain),
                key=lambda period: period.start,
            )
            if not grain_periods:
                raise ValueError(
                    f"Calendar '{key}' declared grain '{grain}' has no periods; add at "
                    "least one period for every declared grain."
                )
            values = [period.value for period in grain_periods]
            if len(values) != len(set(values)):
                raise ValueError(
                    f"Calendar '{key}' grain '{grain}' has duplicate period values; "
                    "each value must be unique within its grain."
                )
            for previous, current in zip(grain_periods, grain_periods[1:]):
                if previous.end == date.max:
                    raise ValueError(
                        f"Calendar '{key}' grain '{grain}' period '{previous.name}' ends "
                        "on 9999-12-31 and cannot have a successor period."
                    )
                expected = previous.end + timedelta(days=1)
                if current.start != expected:
                    problem = "overlap" if current.start <= previous.end else "gap"
                    raise ValueError(
                        f"Calendar '{key}' grain '{grain}' has a {problem} between "
                        f"periods '{previous.name}' and '{current.name}'; period starts "
                        "must equal the previous end plus one day."
                    )

    return CalendarDef(
        key=key,
        version=version,
        periods=tuple(periods),
        grains=grains,
        timezone=timezone,
    )


def resolve_period(calendar: CalendarDef, period_name: str) -> PeriodDef:
    """Resolve one exact period name without guessing or fallback."""
    for period in calendar.periods:
        if period.name == period_name:
            return period
    available = sorted(period.name for period in calendar.periods)
    suggestions = difflib.get_close_matches(period_name, available, n=3, cutoff=0.5)
    hint = f" Did you mean: {suggestions}?" if suggestions else ""
    raise ValueError(
        f"Period '{period_name}' is not declared in calendar '{calendar.key}'."
        f"{hint} Available: {available}"
    )


@dataclass(frozen=True)
class ParsedCalendarPeriod:
    column: str
    target: str
    grain: str
    calendar: CalendarDef | None
    content_hash: str | None

    @property
    def periods(self):
        if self.calendar is None:
            return ()
        return tuple(period for period in self.calendar.periods if period.grain == self.grain)

    def definition(self):
        if self.calendar is None:
            return {"column": self.column, "target": self.target, "grain": self.grain, "calendar": "civil"}
        return {"column": self.column, "target": self.target, "grain": self.grain,
                "calendar": self.calendar.key, "sha256": self.content_hash}


def calendar_input_fields(tables, joins):
    """Joined output names and their possible source fields (both sides of USING)."""
    by_alias = {table.alias: table for table in tables}
    if not tables or any(not table.fields for table in tables):
        raise ValueError("[calendar_period] declare source fields to establish the DATE input and new target")
    if any(j.alias_left not in by_alias or j.alias_right not in by_alias for j in joins):
        raise ValueError("[calendar_period] joins require explicit source fields for each alias")
    base = by_alias[joins[0].alias_left] if joins else tables[0]
    fields = {}

    def add(spec):
        key = spec.target.casefold()
        if key in fields:
            raise ValueError(f"[calendar_period] ambiguous joined column {spec.target!r}; rename it in fields")
        fields[key] = [spec]

    for spec in base.fields:
        add(spec)
    for join in joins:
        if join.join_type in ("left_anti", "left_semi"):
            continue
        for spec in by_alias[join.alias_right].fields:
            if spec.target in join.keys_right:
                if join.keys_left == join.keys_right:
                    if spec.target.casefold() not in fields:
                        raise ValueError(f"[calendar_period] missing left join key {spec.target!r}")
                    fields[spec.target.casefold()].append(spec)
                elif spec.target.casefold() in fields:
                    raise ValueError(f"[calendar_period] rename ambiguous right join key {spec.target!r}")
            else:
                add(spec)
    return fields


def _produces_date(spec):
    if not spec.ops:
        return False
    op = spec.ops[-1]
    return op.name == "to_date" or (op.name == "cast" and tuple(a.lower() for a in op.args) == ("date",))


def calendar_identity_fields(parsed):
    """Direct calendar casts, indexed by table alias and projected field name."""
    if not parsed.calendar_period:
        return {}
    fields = calendar_input_fields(parsed.tables, parsed.joins)
    # A USING key can originate on either side. A chained period has no source field.
    inputs = {binding.column.casefold() for binding in parsed.calendar_period}
    identities = {}
    for table in parsed.tables:
        projections = {}
        for spec in table.fields:
            key = spec.target.casefold()
            if key in inputs and any(spec is field for field in fields.get(key, ())):
                if len(spec.ops) == 1 and spec.ops[0].name == "cast" and _produces_date(spec):
                    projections[spec.target] = spec.source
        if projections:
            identities[table.alias] = projections
    return identities


def require_calendar_dates(fields, column_types):
    """Check physical types before projection, including on an empty source."""
    for source in fields.values():
        matches = [dtype for name, dtype in column_types.items() if name.casefold() == source.casefold()]
        if len(matches) != 1 or matches[0].lower() != "date":
            raise ValueError(f"calendar_period requires DATE input for cast:date on {source!r}")


def check_calendar_table_types(parsed, read_types):
    identities = calendar_identity_fields(parsed)
    for table in parsed.tables:
        if fields := identities.get(table.alias):
            require_calendar_dates(fields, read_types(table.name))


def refuse_civil_override(directory):
    """Reserve the built-in name, including when a dangling symlink occupies it."""
    try:
        Path(directory, "calendars", "civil.yaml").lstat()
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ValueError("[calendar_period] cannot verify absence of calendars/civil.yaml") from exc
    raise ValueError("[calendar_period] civil is built in; remove calendars/civil.yaml")


def validate_calendar_identifiers(entry):
    for name in ("column", "calendar", "grain", "target"):
        value = entry.get(name)
        if not isinstance(value, str) or not _SAFE_IDENTIFIER.fullmatch(value):
            raise ValueError(f"[calendar_period] {name} must be a SQL identifier")


def calendar_periods(schema_dict, tables, joins):
    """Bind the normalized calendar snapshot to statically typed source projections."""
    from hashlib import sha256
    import yaml

    bindings = []
    fields = calendar_input_fields(tables, joins)
    dates = {key for key, sources in fields.items() if all(_produces_date(spec) for spec in sources)}
    names = {key: sources[0].target for key, sources in fields.items()}
    for entry in schema_dict["calendar_period"]:
        validate_calendar_identifiers(entry)
        column, grain, target = entry["column"], entry["grain"], entry["target"]
        if entry["calendar"] == "civil":
            if grain not in _GRAINS or "definition" in entry:
                raise ValueError("[calendar_period] civil requires a supported grain and no definition")
            calendar = None
            content_hash = None
        else:
            text = entry.get("definition")
            if not isinstance(text, str):
                raise ValueError("[calendar_period] load the calendar relative to the pipeline YAML first")
            try:
                calendar = parse_calendar(yaml.safe_load(text))
            except yaml.YAMLError as exc:
                raise ValueError(f"[calendar_period] malformed calendar {entry['calendar']!r}") from exc
            if calendar.key != entry["calendar"] or grain not in calendar.grains:
                raise ValueError(f"[calendar_period] calendar {calendar.key!r} does not declare requested key/grain "
                                 f"{entry['calendar']!r}/{grain!r}")
            content_hash = sha256(text.encode()).hexdigest()
        if column.casefold() not in dates:
            raise ValueError(f"[calendar_period] {column!r} requires a proven DATE; timestamp or unknown type")
        for spec in fields.get(column.casefold(), ()):
            if spec.ops[-1].name == "cast" and (len(spec.ops) != 1 or not spec.source):
                raise ValueError("[calendar_period] cast:date requires a direct DATE source field")
        column = names[column.casefold()]
        if target.casefold() in names:
            raise ValueError(f"[calendar_period] target {target!r} already exists")
        names[target.casefold()] = target
        dates.add(target.casefold())
        bindings.append(ParsedCalendarPeriod(column, target, grain, calendar, content_hash))
    return tuple(bindings)
