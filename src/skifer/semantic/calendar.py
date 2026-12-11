"""Versioned, declarative semantic calendar definitions."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
import difflib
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
        timezone = payload.get("timezone")
        if timezone is not None:
            raise ValueError(
                f"Historical calendar '{key}' cannot declare timezone without grains; "
                "add grains to use the declared-grain calendar format."
            )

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
            if grain is not None or raw_value is not None:
                raise ValueError(
                    f"Historical calendar '{key}' period '{name}' cannot declare grain "
                    "or value without calendar grains; add grains to use the "
                    "declared-grain calendar format."
                )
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
