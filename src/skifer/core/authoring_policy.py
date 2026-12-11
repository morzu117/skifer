"""Shared, Spark-free policy for author-authored executable SQL fragments."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import Any
import warnings

from skifer.core.ir import ParsedColumnSpec, ParsedFilter, ParsedOp, ParsedSchema
from skifer.core.op_catalog import (
    COLUMN_OPS,
    FILTER_OPERATORS,
    resolve_column_op,
    resolve_filter_operator,
)
from skifer.core.schema_loader import LocalizedIssue


_REMEDIES = {
    "expr": "Use a catalogue operation, or a Column rule on a Spark runtime.",
    "sql filter": "Use a typed filter operator, e.g. amount:less_than:0.",
    "custom SQL check": "Use custom_checks[].violations.",
    "loader filter_expr": "Use the loader's `filter` argument (filter grammar).",
    "free-text schedule": (
        "Use a structured schedule ({every: 6, unit: hours} or "
        "{cron: \"0 0 6 * * ?\", timezone: Europe/Paris})."
    ),
}


@dataclass
class _AuthoringRunState:
    legacy_warning_emitted: bool = False


_AUTHORING_RUN: ContextVar[_AuthoringRunState | None] = ContextVar(
    "skifer_authoring_run",
    default=None,
)


@contextmanager
def authoring_run_scope() -> Iterator[None]:
    """Share one warning state across nested calls in a public run."""
    if _AUTHORING_RUN.get() is not None:
        yield
        return
    token = _AUTHORING_RUN.set(_AuthoringRunState())
    try:
        yield
    finally:
        _AUTHORING_RUN.reset(token)


def authoring_run_boundary(function: Callable[..., Any]) -> Callable[..., Any]:
    """Decorate a public entry so its internal calls share one run scope."""
    @wraps(function)
    def scoped(*args: Any, **kwargs: Any) -> Any:
        with authoring_run_scope():
            return function(*args, **kwargs)

    return scoped


def _claim_legacy_warning() -> bool:
    state = _AUTHORING_RUN.get()
    if state is None:
        return True
    if state.legacy_warning_emitted:
        return False
    state.legacy_warning_emitted = True
    return True


def resolve_allow_raw_sql(
    env_config: Mapping | None,
    *,
    explicit: bool | None = None,
) -> bool:
    """Resolve the single authoring-policy switch; absence is strict."""
    if explicit is not None:
        if not isinstance(explicit, bool):
            raise ValueError("allow_raw_sql must be a boolean or None")
        return explicit
    if env_config is None or "allow_raw_sql" not in env_config:
        return False
    value = env_config["allow_raw_sql"]
    if not isinstance(value, bool):
        raise ValueError("environment.allow_raw_sql must be a boolean")
    return value is True


def warn_legacy_raw_sql(gate_count: int, *, stacklevel: int = 2) -> None:
    """Warn once at a public run boundary when legacy author SQL is exercised."""
    if gate_count <= 0:
        return
    if not _claim_legacy_warning():
        return
    warnings.warn(
        "authoring.raw_sql — legacy allow_raw_sql waiver used for "
        f"{gate_count} author-SQL gate(s) in this run. Run `skifer lint` to "
        "inventory them and migrate to catalogue operations, typed filters, "
        "declarative checks, or Column rules.",
        FutureWarning,
        stacklevel=stacklevel,
    )


def _policy_location_issue(
    issues: list[LocalizedIssue],
    *,
    source: str | Path | None,
    path: str,
) -> None:
    message = (
        f"authoring.policy — {_source_label(source)}, {path} — allow_raw_sql is only "
        "valid on the operator's config.yaml environment; pipeline YAML cannot "
        "enable legacy author SQL."
    )
    issues.append(LocalizedIssue(code="authoring.policy", message=message, path=path))


class AuthoringPolicyError(ValueError):
    """Raised when strict authoring rejects one or more localized constructs."""

    def __init__(self, issues: tuple[LocalizedIssue, ...]) -> None:
        self.issues = issues
        super().__init__("\n".join(issue.message for issue in issues))


@dataclass(frozen=True)
class AuthoringIssue:
    """One strict-authoring issue with structured presentation metadata."""

    code: str
    message: str
    path: str
    file: str
    remedy: str


class _AuthoringIssueCollector(list[LocalizedIssue]):
    def __init__(self) -> None:
        super().__init__()
        self.details: list[AuthoringIssue] = []


def _source_label(source: str | Path | None) -> str:
    return str(source) if source is not None else "<inline>"


def _issue(
    issues: list[LocalizedIssue],
    *,
    source: str | Path | None,
    path: str,
    kind: str,
) -> None:
    detail = f"{kind} is not allowed in strict mode."
    message = (
        f"authoring.raw_sql — {_source_label(source)}, {path} — {detail} "
        f"{_REMEDIES[kind]}"
    )
    issues.append(LocalizedIssue(code="authoring.raw_sql", message=message, path=path))
    if isinstance(issues, _AuthoringIssueCollector):
        issues.details.append(
            AuthoringIssue(
                code="authoring.raw_sql",
                message=detail,
                path=path,
                file=_source_label(source),
                remedy=_REMEDIES[kind],
            )
        )


def _raw_filter_operator(operator: Any) -> bool:
    canonical = resolve_filter_operator(str(operator)) if operator is not None else None
    spec = FILTER_OPERATORS.get(canonical) if canonical else None
    return bool(spec and spec.requires_raw_sql)


def _filter_operator(item: Any) -> Any:
    if isinstance(item, ParsedFilter):
        return item.operator
    if isinstance(item, str):
        parts = item.split(":", 2)
        return parts[1] if len(parts) > 1 else None
    if not isinstance(item, dict):
        return None
    if "operator" in item:
        return item.get("operator")
    if len(item) == 1:
        value = next(iter(item.values()))
        if isinstance(value, dict) and len(value) == 1:
            return next(iter(value))
    return None


def _check_filters(
    values: Any,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
) -> None:
    if isinstance(values, dict):
        values = [{column: value} for column, value in values.items()]
    for index, item in enumerate(values or []):
        if _raw_filter_operator(_filter_operator(item)):
            _issue(
                issues,
                source=source,
                path=f"{path}[{index}]",
                kind="sql filter",
            )


def _check_filter_groups(
    groups: Any,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
) -> None:
    for group_index, group in enumerate(groups or []):
        _check_filters(
            group,
            path=f"{path}[{group_index}]",
            source=source,
            issues=issues,
        )


def _check_condition(
    condition: Any,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
) -> None:
    if isinstance(condition, ParsedOp):
        if condition.name == "when":
            raw = ",".join(str(arg) for arg in condition.args)
            operator = raw.split(":", 1)[0]
        else:
            operator = condition.name
    else:
        operator = str(condition).split(":", 1)[0]
    if _raw_filter_operator(operator):
        _issue(issues, source=source, path=path, kind="sql filter")


def _check_op(
    op: Any,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
) -> None:
    if isinstance(op, ParsedOp):
        name = resolve_column_op(op.name) or op.name
        if name == "when":
            _check_condition(op, path=path, source=source, issues=issues)
            return
        if name in {"then", "else"}:
            if op.args:
                _check_op(
                    ",".join(str(arg) for arg in op.args),
                    path=path,
                    source=source,
                    issues=issues,
                )
            return
        spec = COLUMN_OPS.get(name)
        if spec and spec.requires_raw_sql:
            _issue(issues, source=source, path=path, kind="expr")
        return

    if not isinstance(op, str):
        return
    name, separator, payload = op.partition(":")
    canonical = resolve_column_op(name.strip()) or name.strip()
    if canonical == "when":
        _check_condition(payload, path=path, source=source, issues=issues)
    elif canonical in {"then", "else"}:
        if separator:
            _check_op(payload, path=path, source=source, issues=issues)
    else:
        spec = COLUMN_OPS.get(canonical)
        if spec and spec.requires_raw_sql:
            _issue(issues, source=source, path=path, kind="expr")


def _check_dict_column_spec(
    spec: Any,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
) -> None:
    if isinstance(spec, dict):
        ops = spec.get("ops", [])
    elif isinstance(spec, (list, tuple)) and len(spec) > 2:
        ops = spec[2]
    else:
        ops = []
    if not isinstance(ops, list):
        ops = [ops]
    for op_index, op in enumerate(ops):
        op_path = f"{path}.ops[{op_index}]"
        if isinstance(op, dict):
            if "when" in op:
                _check_condition(
                    op["when"],
                    path=f"{op_path}.when",
                    source=source,
                    issues=issues,
                )
            if "then" in op:
                _check_op(
                    op["then"],
                    path=f"{op_path}.then",
                    source=source,
                    issues=issues,
                )
            if "else" in op:
                _check_op(
                    op["else"],
                    path=f"{op_path}.else",
                    source=source,
                    issues=issues,
                )
            for name, value in op.items():
                if name not in {"when", "then", "else"}:
                    _check_op(
                        f"{name}:{value}",
                        path=op_path,
                        source=source,
                        issues=issues,
                    )
        else:
            _check_op(op, path=op_path, source=source, issues=issues)


def _check_ir_column_spec(
    spec: ParsedColumnSpec,
    *,
    path: str,
    source: str | Path | None,
    issues: list[LocalizedIssue],
    document_spec: Any = None,
) -> None:
    if isinstance(document_spec, dict):
        document_ops = document_spec.get("ops", [])
    elif isinstance(document_spec, (list, tuple)) and len(document_spec) > 2:
        document_ops = document_spec[2]
    else:
        document_ops = []
    if not isinstance(document_ops, list):
        document_ops = [document_ops]

    def member_path(member: str, occurrence: int, fallback: str) -> str:
        seen = 0
        for document_index, document_op in enumerate(document_ops):
            if isinstance(document_op, dict):
                matches = member in document_op
                suffix = f".{member}"
            elif isinstance(document_op, str):
                name = document_op.partition(":")[0].strip()
                matches = (resolve_column_op(name) or name) == member
                suffix = ""
            else:
                matches = False
                suffix = ""
            if matches:
                if seen == occurrence:
                    return f"{path}.ops[{document_index}]{suffix}"
                seen += 1
        return fallback

    for op_index, op in enumerate(spec.ops):
        _check_op(
            op,
            path=f"{path}.ops[{op_index}]",
            source=source,
            issues=issues,
        )
    for branch_index, branch in enumerate(spec.when_chain):
        branch_path = f"{path}.ops[{branch_index}]"
        _check_condition(
            branch.condition,
            path=member_path("when", branch_index, f"{branch_path}.when"),
            source=source,
            issues=issues,
        )
        _check_op(
            branch.then,
            path=member_path("then", branch_index, f"{branch_path}.then"),
            source=source,
            issues=issues,
        )
    if spec.otherwise is not None:
        _check_op(
            spec.otherwise,
            path=member_path(
                "else",
                0,
                f"{path}.ops[{len(spec.when_chain)}].else",
            ),
            source=source,
            issues=issues,
        )


def _check_dict(
    schema: dict,
    *,
    source: str | Path | None,
    prefix: str,
    issues: list[LocalizedIssue],
) -> None:
    def located(path: str) -> str:
        return f"{prefix}{path}"

    if "allow_raw_sql" in schema:
        _policy_location_issue(
            issues,
            source=source,
            path=located("allow_raw_sql"),
        )

    for partial_index, partial in enumerate(schema.get("partials", [])):
        child = partial.get("schema") if isinstance(partial, dict) else None
        if not isinstance(child, (dict, ParsedSchema)):
            continue
        child_source = partial.get("resolved_path") or partial.get("path") or source
        _check_schema(
            child,
            source=child_source,
            prefix=located(f"partials[{partial_index}]:"),
            issues=issues,
        )

    for table_index, table in enumerate(schema.get("tables", [])):
        table_path = located(f"tables[{table_index}]")
        arguments = table.get("arguments", {})
        if isinstance(arguments, dict) and "allow_raw_sql" in arguments:
            _policy_location_issue(
                issues,
                source=source,
                path=f"{table_path}.arguments.allow_raw_sql",
            )
        _check_filters(
            table.get("filter", []),
            path=f"{table_path}.filter",
            source=source,
            issues=issues,
        )
        _check_filter_groups(
            table.get("filter_groups", []),
            path=f"{table_path}.filter_groups",
            source=source,
            issues=issues,
        )
        for field_index, field in enumerate(table.get("fields", [])):
            _check_dict_column_spec(
                field,
                path=f"{table_path}.fields[{field_index}]",
                source=source,
                issues=issues,
            )
        arguments = table.get("arguments", {})
        if isinstance(arguments, dict) and "filter" in arguments:
            _check_filters(
                arguments["filter"],
                path=f"{table_path}.arguments.filter",
                source=source,
                issues=issues,
            )
        if isinstance(arguments, dict) and "filter_expr" in arguments:
            _issue(
                issues,
                source=source,
                path=f"{table_path}.arguments.filter_expr",
                kind="loader filter_expr",
            )

    for section in ("add_columns", "select_final"):
        for index, spec in enumerate(schema.get(section, [])):
            _check_dict_column_spec(
                spec,
                path=located(f"{section}[{index}]"),
                source=source,
                issues=issues,
            )

    _check_filters(
        schema.get("where", []),
        path=located("where"),
        source=source,
        issues=issues,
    )
    _check_filter_groups(
        schema.get("where_groups", []),
        path=located("where_groups"),
        source=source,
        issues=issues,
    )
    aggregate = schema.get("aggregate") or {}
    _check_filters(
        aggregate.get("having", []),
        path=located("aggregate.having"),
        source=source,
        issues=issues,
    )

    observability = schema.get("observability") or {}
    for check_index, check in enumerate(observability.get("custom_checks", [])):
        if isinstance(check, dict) and "sql" in check:
            _issue(
                issues,
                source=source,
                path=located(f"observability.custom_checks[{check_index}].sql"),
                kind="custom SQL check",
            )

    materialization = schema.get("materialization")
    if isinstance(materialization, dict) and isinstance(materialization.get("schedule"), str):
        _issue(
            issues,
            source=source,
            path=located("materialization.schedule"),
            kind="free-text schedule",
        )


def _check_ir(
    schema: ParsedSchema,
    *,
    source: str | Path | None,
    prefix: str,
    issues: list[LocalizedIssue],
) -> None:
    def located(path: str) -> str:
        return f"{prefix}{path}"

    if schema.raw and "allow_raw_sql" in schema.raw:
        _policy_location_issue(
            issues,
            source=source,
            path=located("allow_raw_sql"),
        )

    for partial_index, partial in enumerate(schema.partials):
        _check_schema(
            partial.schema,
            source=partial.resolved_path or source,
            prefix=located(f"partials[{partial_index}]:"),
            issues=issues,
        )

    for table_index, table in enumerate(schema.tables):
        table_path = located(f"tables[{table_index}]")
        document_tables = schema.raw.get("tables", []) if schema.raw else []
        document_table = (
            document_tables[table_index]
            if table_index < len(document_tables)
            else {}
        )
        document_fields = document_table.get("fields", [])
        if "allow_raw_sql" in table.loader_args:
            _policy_location_issue(
                issues,
                source=source,
                path=f"{table_path}.arguments.allow_raw_sql",
            )
        _check_filters(
            table.filters,
            path=f"{table_path}.filter",
            source=source,
            issues=issues,
        )
        _check_filter_groups(
            table.filter_groups,
            path=f"{table_path}.filter_groups",
            source=source,
            issues=issues,
        )
        for field_index, field in enumerate(table.fields):
            _check_ir_column_spec(
                field,
                path=f"{table_path}.fields[{field_index}]",
                source=source,
                issues=issues,
                document_spec=(
                    document_fields[field_index]
                    if field_index < len(document_fields)
                    else None
                ),
            )
        if "filter" in table.loader_args:
            _check_filters(
                table.loader_args["filter"],
                path=f"{table_path}.arguments.filter",
                source=source,
                issues=issues,
            )
        if "filter_expr" in table.loader_args:
            _issue(
                issues,
                source=source,
                path=f"{table_path}.arguments.filter_expr",
                kind="loader filter_expr",
            )

    for section, specs in (
        ("add_columns", schema.add_columns),
        ("select_final", schema.select_final),
    ):
        document_specs = schema.raw.get(section, []) if schema.raw else []
        for index, spec in enumerate(specs):
            _check_ir_column_spec(
                spec,
                path=located(f"{section}[{index}]"),
                source=source,
                issues=issues,
                document_spec=(
                    document_specs[index] if index < len(document_specs) else None
                ),
            )

    _check_filters(schema.where, path=located("where"), source=source, issues=issues)
    _check_filter_groups(
        schema.where_groups,
        path=located("where_groups"),
        source=source,
        issues=issues,
    )
    if schema.aggregate is not None:
        _check_filters(
            schema.aggregate.having,
            path=located("aggregate.having"),
            source=source,
            issues=issues,
        )
    if isinstance(schema.materialization, dict) and isinstance(
        schema.materialization.get("schedule"), str
    ):
        _issue(
            issues,
            source=source,
            path=located("materialization.schedule"),
            kind="free-text schedule",
        )

    observability = schema.raw.get("observability", {}) if schema.raw else {}
    for check_index, check in enumerate(observability.get("custom_checks", [])):
        if isinstance(check, dict) and "sql" in check:
            _issue(
                issues,
                source=source,
                path=located(f"observability.custom_checks[{check_index}].sql"),
                kind="custom SQL check",
            )


def _check_schema(
    schema: dict | ParsedSchema,
    *,
    source: str | Path | None,
    prefix: str,
    issues: list[LocalizedIssue],
) -> None:
    if isinstance(schema, ParsedSchema):
        _check_ir(schema, source=source, prefix=prefix, issues=issues)
    elif isinstance(schema, dict):
        _check_dict(schema, source=source, prefix=prefix, issues=issues)
    else:
        raise TypeError("schema must be a normalized dict or ParsedSchema")


def check_authoring(
    schema: dict | ParsedSchema,
    *,
    source: str | Path | None = None,
) -> tuple[LocalizedIssue, ...]:
    """Return localized strict-authoring violations without raising."""
    issues: list[LocalizedIssue] = []
    _check_schema(schema, source=source, prefix="", issues=issues)
    return tuple(issues)


def check_authoring_details(
    schema: dict | ParsedSchema,
    *,
    source: str | Path | None = None,
) -> tuple[AuthoringIssue, ...]:
    """Return strict-authoring issues with file and remedy kept structured."""
    issues = _AuthoringIssueCollector()
    _check_schema(schema, source=source, prefix="", issues=issues)
    return tuple(issues.details)


def enforce_authoring(
    schema: dict | ParsedSchema,
    *,
    allow_raw_sql: bool,
    source: str | Path | None = None,
    warn_legacy: bool = True,
) -> None:
    """Enforce strict authoring and reject pipeline-local policy overrides."""
    allow_raw_sql = resolve_allow_raw_sql(None, explicit=allow_raw_sql)
    issues = check_authoring(schema, source=source)
    policy_issues = tuple(issue for issue in issues if issue.code == "authoring.policy")
    if policy_issues:
        raise AuthoringPolicyError(policy_issues)
    raw_sql_issues = tuple(issue for issue in issues if issue.code == "authoring.raw_sql")
    if allow_raw_sql:
        if warn_legacy:
            warn_legacy_raw_sql(len(raw_sql_issues), stacklevel=3)
        return
    if raw_sql_issues:
        raise AuthoringPolicyError(raw_sql_issues)
