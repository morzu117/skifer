"""Render common Spark SQL to a closed set of target dialects.

Snowflake always quotes identifiers and preserves their authored case. An unquoted
Snowflake table created as orders is named ORDERS: models must spell it ORDERS.
"""

import re

TARGETS = ("databricks", "duckdb", "snowflake", "fabric")

FABRIC_ALLOWED_FUNCTIONS = frozenset({
    "COUNT", "COUNT_BIG", "SUM", "MIN", "MAX", "AVG", "STDEV", "VAR",
    "APPROX_COUNT_DISTINCT", "UPPER", "LOWER", "TRIM", "LEN", "SUBSTRING",
    "ROUND", "ABS", "CEILING", "COALESCE", "CAST", "TRY_CAST", "CASE",
})


class DialectError(ValueError):
    """SQL cannot be rendered for the requested target."""


def _fabric_function_name(node, exp) -> str | None:
    """Return the callable name emitted for Fabric, excluding SQL syntax nodes."""
    if isinstance(node, (exp.And, exp.Or, exp.Exists)):
        return None
    if isinstance(node, exp.If) and isinstance(node.parent, exp.Case):
        return None
    if isinstance(node, exp.Anonymous):
        return node.name.upper()
    if isinstance(node, exp.Count):
        return "COUNT_BIG" if node.args.get("big_int") else "COUNT"
    if isinstance(node, exp.ApproxDistinct):
        return "APPROX_COUNT_DISTINCT"
    if isinstance(node, exp.Stddev):
        return "STDEV"
    if isinstance(node, exp.Length):
        return "LEN"
    if isinstance(node, exp.Ceil):
        return "CEILING"
    return node.sql_name().upper()


def _guard_fabric_rendered(statement, exp) -> None:
    """Refuse target SQL outside Skifer's closed, known-safe Fabric surface."""
    for function in statement.find_all(exp.Func):
        name = _fabric_function_name(function, exp)
        if name is not None and name not in FABRIC_ALLOWED_FUNCTIONS:
            raise DialectError(f"Function {name!r} is not allowed for target 'fabric'.")
    if statement.find(exp.Bracket) is not None:
        raise DialectError("Construction 'array index' is not allowed for target 'fabric'.")
    for join in statement.find_all(exp.Join):
        if join.args.get("using"):
            raise DialectError("Construction 'USING' is not allowed for target 'fabric'.")
    for select in statement.find_all(exp.Select):
        having = select.args.get("having")
        if having is None:
            continue
        aliases = {
            projection.alias.casefold()
            for projection in select.expressions
            if isinstance(projection, exp.Alias)
        }
        if any(
            column.find_ancestor(exp.Select) is select
            and column.name.casefold() in aliases
            for column in having.find_all(exp.Column)
        ):
            raise DialectError(
                "HAVING cannot reference a SELECT alias for target 'fabric'."
            )


def _render_fabric(source: str, sqlglot, exp, error_level) -> str:
    """Render Spark SQL to Fabric after the two name-only AST corrections."""
    statements = sqlglot.parse(source, read="spark")
    if len(statements) != 1 or statements[0] is None:
        raise DialectError("SQL must render to exactly one statement.")

    def correct_function_name(node):
        if isinstance(node, exp.Variance):
            return exp.Anonymous(this="VAR", expressions=[node.this.copy()])
        if isinstance(node, exp.ApproxDistinct):
            return exp.Anonymous(
                this="APPROX_COUNT_DISTINCT", expressions=[node.this.copy()]
            )
        return node

    corrected = statements[0].transform(correct_function_name)
    rendered = corrected.sql(
        dialect="fabric", unsupported_level=error_level.RAISE
    )
    if corrected.find(exp.Bracket) is not None:
        _guard_fabric_rendered(corrected, exp)
    rendered_statement = sqlglot.parse_one(rendered, read="fabric")
    _guard_fabric_rendered(rendered_statement, exp)
    return rendered


def render(sql: str, target: str) -> str:
    """Render one statement; Databricks preserves the source byte for byte."""
    if target not in TARGETS:
        raise DialectError(f"Unknown SQL dialect {target!r}; expected one of {TARGETS}.")
    if target == "databricks":
        return sql
    try:
        import sqlglot
        from sqlglot import exp
        from sqlglot.errors import ErrorLevel, SqlglotError
    except ImportError as exc:
        raise DialectError(
            f"SQL rendering for '{target}' requires sqlglot: pip install skifer[dialects]"
        ) from exc

    # Spark's reader interprets doubled quotes as adjacent literals. Normalize
    # only literal interiors, leaving backticked identifiers untouched.
    token = re.compile(r"`(?:[^`]|``)*`|'(?:[^']|'')*'")
    source = token.sub(
        lambda m: m.group(0) if m.group(0).startswith("`")
        else "'" + m.group(0)[1:-1].replace("''", "\\'") + "'",
        sql,
    )
    if target == "fabric":
        try:
            return _render_fabric(source, sqlglot, exp, ErrorLevel)
        except SqlglotError as exc:
            raise DialectError("SQL cannot be rendered for 'fabric'.") from exc
    try:
        statements = sqlglot.transpile(
            source, read="spark", write=target, unsupported_level=ErrorLevel.RAISE,
            identify=target == "snowflake",
        )
    except SqlglotError as exc:
        raise DialectError(f"SQL cannot be rendered for '{target}'.") from exc
    if len(statements) != 1 or not statements[0]:
        raise DialectError("SQL must render to exactly one statement.")
    return statements[0]
