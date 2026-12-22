"""Render common Spark SQL to a closed set of target dialects.

Snowflake always quotes identifiers and preserves their authored case. An unquoted
Snowflake table created as orders is named ORDERS: models must spell it ORDERS.
"""

import re

TARGETS = ("databricks", "duckdb", "snowflake", "fabric")

# These names are deliberately strings: sqlglot is an optional dependency and must
# remain lazily imported. This is the complete AST surface accepted on both sides of
# the Fabric render. A valid T-SQL construct absent here is refused until reviewed.
FABRIC_ALLOWED_NODE_CLASSES = frozenset({
    "Add", "Sub", "Mul", "Neg", "Boolean",
    "Abs", "Alias", "And", "Anonymous", "ApproxDistinct", "Avg", "Between",
    "CTE", "Case", "Cast", "Ceil", "Coalesce", "Column", "Count", "DataType",
    "DataTypeParam", "Distinct", "EQ", "Except", "Exists", "From", "GT", "GTE",
    "Group", "Having", "Identifier", "If", "In", "Intersect", "Is", "Join",
    "LT", "LTE", "Length", "Like", "Limit", "Literal", "Lower", "Max", "Min",
    "NEQ", "Not", "Null", "Or", "Order", "Ordered", "Paren", "Round", "Select",
    "RowNumber", "Window",
    "Star", "Stddev", "Subquery", "Substring", "Sum", "Table", "TableAlias",
    "Trim", "TryCast", "Union", "Upper", "Var", "Variance", "Where", "With",
})

# Source spellings are the scalar cast types emitted by compile_select after Spark
# parsing. The rendered list is the closed T-SQL surface. Nested ARRAY/MAP/STRUCT are
# intentionally absent. Semantic parity of LEN, integer AVG and integer division is a
# Plan 48.2 capability concern; this guard only proves syntactic shape.
FABRIC_ALLOWED_SOURCE_CAST_TYPES = frozenset({
    "BIGINT", "BINARY", "BOOLEAN", "CHAR", "DATE", "DATETIME", "DECIMAL",
    "DOUBLE", "FLOAT", "INT", "REAL", "SMALLINT", "TEXT", "TIMESTAMPNTZ",
    "TIMESTAMPTZ", "TINYINT", "VARCHAR",
})
FABRIC_ALLOWED_CAST_TYPES = frozenset({
    "BIGINT", "BINARY", "BIT", "CHAR", "DATE", "DATETIME2", "DECIMAL", "FLOAT",
    "INT", "REAL", "SMALLINT", "TINYINT", "VARCHAR",
})

# Exact arities accepted from compile_select and QueryResolver. Refusing other valid
# arities is intentional until they have an executed Fabric parity case.
FABRIC_FUNCTION_ARITIES = {
    "ABS": frozenset({1}),
    "APPROX_COUNT_DISTINCT": frozenset({1}),
    "AVG": frozenset({1}),
    "CAST": frozenset({2}),
    "CEILING": frozenset({1}),
    "COALESCE": frozenset({2}),
    "COUNT": frozenset({1}),
    "COUNT_BIG": frozenset({1}),
    "LEN": frozenset({1}),
    "LOWER": frozenset({1}),
    "MAX": frozenset({1}),
    "MIN": frozenset({1}),
    "ROW_NUMBER": frozenset({0}),
    "ROUND": frozenset({2, 3}),
    "STDEV": frozenset({1}),
    "SUBSTRING": frozenset({3}),
    "SUM": frozenset({1}),
    "TRIM": frozenset({1}),
    "TRY_CAST": frozenset({2}),
    "UPPER": frozenset({1}),
    "VAR": frozenset({1}),
}

_FABRIC_BOOLEAN_NODE_CLASSES = frozenset({
    "And", "Between", "EQ", "Exists", "GT", "GTE", "In", "Is", "Like", "LT",
    "LTE", "NEQ", "Not", "Or",
})
_ASCII_FUNCTION_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class DialectError(ValueError):
    """SQL cannot be rendered for the requested target."""


def _fabric_refuse(construction: str) -> None:
    raise DialectError(
        f"Construction {construction!r} is not allowed for target 'fabric'."
    )


def _fabric_function_name(node, exp) -> str | None:
    """Return the callable name emitted for Fabric, excluding SQL syntax nodes."""
    if isinstance(node, (exp.And, exp.Or, exp.Exists, exp.Case)):
        return None
    if isinstance(node, exp.If) and isinstance(node.parent, exp.Case):
        return None
    if isinstance(node, exp.Anonymous):
        name = node.name
        if not name.isascii() or _ASCII_FUNCTION_NAME.fullmatch(name) is None:
            _fabric_refuse("non-ASCII function name")
        return name.upper()
    if isinstance(node, exp.Count):
        return "COUNT_BIG" if node.args.get("big_int") else "COUNT"
    if isinstance(node, exp.ApproxDistinct):
        return "APPROX_COUNT_DISTINCT"
    if isinstance(node, exp.Variance):
        return "VAR"
    if isinstance(node, exp.Stddev):
        return "STDEV"
    if isinstance(node, exp.Length):
        return "LEN"
    if isinstance(node, exp.Ceil):
        return "CEILING"
    if type(node).__name__ in {"StrToDate", "TsOrDsToDate"}:
        # This is the callable name Fabric's generator would emit; name it in
        # the refusal even when the source-side Spark node has a different name.
        return "STR_TO_TIME"
    return node.sql_name().upper()


def _fabric_guard_query_root(statement, exp) -> None:
    """Require a SELECT or a set operation whose leaves are SELECT queries."""
    set_operations = (exp.Union, exp.Intersect, exp.Except)

    def is_query(node) -> bool:
        while isinstance(node, (exp.Subquery, exp.Paren)):
            node = node.this
        if isinstance(node, exp.Select):
            return True
        return isinstance(node, set_operations) and is_query(node.this) and is_query(
            node.expression
        )

    if not is_query(statement):
        _fabric_refuse(type(statement).__name__)


def _fabric_has_extra_correction_arguments(node) -> bool:
    return any(
        key != "this" and value is not None
        for key, value in node.args.items()
    )


def _fabric_is_unsigned_integer_param(param, exp) -> bool:
    value = param.this if isinstance(param, exp.DataTypeParam) else None
    return (
        isinstance(value, exp.Literal)
        and not value.is_string
        and str(value.this).isascii()
        and str(value.this).isdigit()
    )


def _fabric_is_integer_literal(node, exp, *, minimum: int) -> bool:
    return (
        isinstance(node, exp.Literal)
        and not node.is_string
        and str(node.this).isascii()
        and str(node.this).isdigit()
        and int(node.this) >= minimum
    )


def _guard_fabric_cast_type(data_type, exp, *, rendered: bool) -> None:
    name = data_type.this.name
    # Fabric's parser models LEN(x) as Length(Cast(x, TEXT)); that cast is not
    # present in the rendered SQL and is not part of the admitted CAST surface.
    if (
        rendered
        and name == "TEXT"
        and isinstance(data_type.parent, exp.Cast)
        and isinstance(data_type.parent.parent, exp.Length)
    ):
        return
    allowed = FABRIC_ALLOWED_CAST_TYPES if rendered else FABRIC_ALLOWED_SOURCE_CAST_TYPES
    if data_type.args.get("nested") or name not in allowed:
        _fabric_refuse(f"data type {name}")

    params = list(data_type.expressions)
    if not rendered:
        if name == "DECIMAL":
            valid = len(params) in (1, 2) and all(
                _fabric_is_unsigned_integer_param(item, exp) for item in params
            )
            if valid:
                precision = int(params[0].this.this)
                scale = int(params[1].this.this) if len(params) == 2 else 0
                valid = 1 <= precision <= 38 and 0 <= scale <= precision
        elif name == "BINARY":
            valid = len(params) == 1 and _fabric_is_unsigned_integer_param(
                params[0], exp
            )
            if valid:
                valid = 1 <= int(params[0].this.this) <= 8000
        else:
            valid = not params
        if not valid:
            _fabric_refuse(f"{name} cast parameters")
        return

    if name in {"VARCHAR", "CHAR"}:
        valid = len(params) == 1
        if valid and isinstance(params[0], exp.DataTypeParam):
            value = params[0].this
            if isinstance(value, exp.Var):
                valid = name == "VARCHAR" and value.this == "MAX"
            else:
                valid = _fabric_is_unsigned_integer_param(params[0], exp)
                if valid:
                    valid = 1 <= int(value.this) <= 8000
        else:
            valid = False
    elif name == "DECIMAL":
        valid = len(params) in (1, 2) and all(
            _fabric_is_unsigned_integer_param(item, exp) for item in params
        )
        if valid:
            precision = int(params[0].this.this)
            scale = int(params[1].this.this) if len(params) == 2 else 0
            valid = 1 <= precision <= 38 and 0 <= scale <= precision
    elif name == "BINARY":
        valid = len(params) == 1 and _fabric_is_unsigned_integer_param(params[0], exp)
        if valid:
            valid = 1 <= int(params[0].this.this) <= 8000
    elif name == "DATETIME2":
        valid = len(params) == 1 and _fabric_is_unsigned_integer_param(params[0], exp)
        if valid:
            valid = 0 <= int(params[0].this.this) <= 7
    else:
        valid = not params
    if not valid:
        _fabric_refuse(f"{name} cast parameters")


def _fabric_predicate_is_in_value_position(node, exp) -> bool:
    current = node
    while current.parent is not None and (
        type(current.parent).__name__ in _FABRIC_BOOLEAN_NODE_CLASSES
        or isinstance(current.parent, exp.Paren)
    ):
        current = current.parent
    parent = current.parent
    if isinstance(parent, (exp.Where, exp.Having)) and current.arg_key == "this":
        return False
    if isinstance(parent, exp.Join) and current.arg_key == "on":
        return False
    if isinstance(parent, exp.If) and current.arg_key == "this":
        return False
    return True


def _guard_fabric_rendered(statement, exp, *, rendered: bool, derived_metrics: bool) -> None:
    """Refuse every AST shape outside Skifer's reviewed Fabric surface."""
    _fabric_guard_query_root(statement, exp)

    for with_node in statement.find_all(exp.With):
        if with_node.parent is not statement:
            _fabric_refuse("nested WITH")
    for join in statement.find_all(exp.Join):
        if join.args.get("method") == "NATURAL":
            _fabric_refuse("NATURAL JOIN")
        if join.args.get("using"):
            _fabric_refuse("USING")
        if rendered:
            if join.args.get("kind") not in {None, "INNER", "CROSS", "OUTER"}:
                _fabric_refuse("JOIN kind")
            if join.args.get("side") not in {None, "LEFT", "RIGHT", "FULL"}:
                _fabric_refuse("JOIN side")
    for set_operation in statement.find_all(exp.Union, exp.Intersect, exp.Except):
        if isinstance(set_operation, exp.Union) and set_operation.args.get("by_name"):
            _fabric_refuse("UNION BY NAME")
        if (
            isinstance(set_operation, (exp.Intersect, exp.Except))
            and set_operation.args.get("distinct") is False
        ):
            _fabric_refuse(f"{type(set_operation).__name__.upper()} ALL")
    if statement.find(exp.Escape) is not None:
        _fabric_refuse("LIKE ESCAPE")
    for like in statement.find_all(exp.Like):
        pattern = like.expression
        if (
            not isinstance(pattern, exp.Literal)
            or not pattern.is_string
            or any(character in str(pattern.this) for character in "[]\\")
        ):
            _fabric_refuse("LIKE pattern")
    for substring in statement.find_all(exp.Substring):
        start = substring.args.get("start")
        length = substring.args.get("length")
        if start is not None and not _fabric_is_integer_literal(start, exp, minimum=1):
            _fabric_refuse("SUBSTRING start")
        if length is not None and not _fabric_is_integer_literal(length, exp, minimum=0):
            _fabric_refuse("SUBSTRING length")
    for window in statement.find_all(exp.Window):
        order = window.args.get("order")
        if not (
            isinstance(window.this, exp.RowNumber)
            and window.args.get("partition_by")
            and all(isinstance(col, exp.Column) for col in window.args["partition_by"])
            and order and len(order.expressions) >= 2
            and all(isinstance(term.this, exp.Column) for term in order.expressions)
            and not window.args.get("alias")
            and not window.args.get("spec")
        ):
            _fabric_refuse("window outside keep_rank")
    for number in statement.find_all(exp.RowNumber):
        if not isinstance(number.parent, exp.Window):
            _fabric_refuse("ROW_NUMBER without a window")
    for distinct in statement.find_all(exp.Distinct):
        if isinstance(distinct.parent, exp.AggFunc) and len(distinct.expressions) != 1:
            _fabric_refuse("aggregate DISTINCT arity")
    if statement.find(exp.Lambda) is not None:
        _fabric_refuse("lambda")

    def civil_trunc(node):
        return (isinstance(node, exp.TimestampTrunc) and isinstance(node.this, exp.Column)
                and isinstance(node.args.get("unit"), exp.Var)
                and node.args["unit"].name in {"DAY", "ISO_WEEK", "MONTH", "QUARTER", "YEAR"})

    for function in statement.find_all(exp.Func):
        if civil_trunc(function):
            continue
        if isinstance(function, (exp.ApproxDistinct, exp.Variance)) and (
            _fabric_has_extra_correction_arguments(function)
        ):
            name = _fabric_function_name(function, exp)
            raise DialectError(
                f"Function {name!r} with extra arguments is not allowed for target "
                "'fabric'."
            )
        if derived_metrics and isinstance(function, exp.Nullif) and function.expression == exp.Literal.number(0):
            continue
        name = _fabric_function_name(function, exp)
        if name is None:
            continue
        arities = FABRIC_FUNCTION_ARITIES.get(name)
        if arities is None:
            raise DialectError(f"Function {name!r} is not allowed for target 'fabric'.")
        arity = sum(1 for _ in function.iter_expressions())
        if arity not in arities:
            raise DialectError(
                f"Function {name!r} has an unsupported arity for target 'fabric'."
            )
    if statement.find(exp.Bracket) is not None:
        _fabric_refuse("array index")
    if statement.find(exp.Interval) is not None:
        _fabric_refuse("INTERVAL")
    if statement.find(exp.ILike) is not None:
        _fabric_refuse("ILIKE")
    for variable in statement.find_all(exp.Var):
        if civil_trunc(variable.parent):
            continue
        parameter = variable.parent
        data_type = parameter.parent if isinstance(parameter, exp.DataTypeParam) else None
        if not (
            isinstance(data_type, exp.DataType)
            and data_type.this.name == "VARCHAR"
            and variable.this == "MAX"
        ):
            _fabric_refuse("Var")
    for star in statement.find_all(exp.Star):
        if any(star.args.get(key) for key in ("except_", "replace", "rename", "ilike")):
            _fabric_refuse("star EXCEPT/REPLACE")
    for group in statement.find_all(exp.Group):
        if group.args.get("all"):
            _fabric_refuse("GROUP BY ALL")
    for node in statement.walk():
        if (
            type(node).__name__ in _FABRIC_BOOLEAN_NODE_CLASSES
            and _fabric_predicate_is_in_value_position(node, exp)
        ):
            _fabric_refuse("predicate in value position")

    for data_type in statement.find_all(exp.DataType):
        _guard_fabric_cast_type(data_type, exp, rendered=rendered)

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
            and not column.table
            and column.name.casefold() in aliases
            for column in having.find_all(exp.Column)
        ):
            raise DialectError(
                "HAVING cannot reference a SELECT alias for target 'fabric'."
            )

    for node in statement.walk():
        name = type(node).__name__
        if derived_metrics and isinstance(node, exp.Div):
            numerator = node.this
            float_type = "FLOAT" if rendered else "DOUBLE"
            if isinstance(numerator, exp.Cast) and numerator.to.this.name == float_type:
                continue
        if derived_metrics and isinstance(node, exp.Nullif) and node.expression == exp.Literal.number(0):
            continue
        if civil_trunc(node):
            continue
        if name not in FABRIC_ALLOWED_NODE_CLASSES:
            _fabric_refuse(name)


def _fabric_project_composite_join(statement, exp):
    """Lower USING for a simple inner/left projection where the left keys survive."""
    if not isinstance(statement, exp.Select) or any(
        value for key, value in statement.args.items()
        if key not in {"with_", "expressions", "from_", "joins"}
    ):
        return
    joins = statement.args.get("joins") or []
    if len(joins) != 1 or not statement.args.get("from_"):
        return
    join = joins[0]
    keys = join.args.get("using") or []
    if (len(keys) < 2 or join.args.get("side") not in (None, "LEFT")
            or join.args.get("kind") not in (None, "INNER", "OUTER") or join.args.get("method")):
        return
    left, right = statement.args["from_"].this, join.this
    if not all(isinstance(table, exp.Table) for table in (left, right)):
        return
    columns = [item.this if isinstance(item, exp.Alias) else item for item in statement.expressions]
    if not all(isinstance(col, exp.Column) and not col.is_star for col in columns):
        return
    names = {key.name.casefold() for key in keys}
    for col in columns:
        if not col.table and col.name.casefold() in names:
            col.set("table", exp.to_identifier(left.alias_or_name, quoted=True))
    join.set("using", None)
    join.set("on", exp.and_(*(exp.column(key.name, left.alias_or_name, quoted=True).eq(
        exp.column(key.name, right.alias_or_name, quoted=True)) for key in keys)))


def _render_fabric(source: str, sqlglot, exp, error_level, derived_metrics: bool) -> str:
    """Render Spark SQL to Fabric after the two name-only AST corrections."""
    statements = sqlglot.parse(source, read="spark")
    if len(statements) != 1 or statements[0] is None:
        raise DialectError("SQL must render to exactly one statement for 'fabric'.")
    statement = statements[0]
    _fabric_project_composite_join(statement, exp)
    _guard_fabric_rendered(statement, exp, rendered=False, derived_metrics=derived_metrics)

    def correct_function_name(node):
        if isinstance(node, exp.Boolean):
            return exp.cast(exp.Literal.number(int(node.this)), "BIT", dialect="fabric")
        if isinstance(node, exp.Variance):
            return exp.Anonymous(this="VAR", expressions=[node.this.copy()])
        if isinstance(node, exp.ApproxDistinct):
            return exp.Anonymous(
                this="APPROX_COUNT_DISTINCT", expressions=[node.this.copy()]
            )
        return node

    corrected = statement.transform(correct_function_name)
    rendered = corrected.sql(
        dialect="fabric", unsupported_level=error_level.RAISE, identify=True
    )
    rendered_statements = sqlglot.parse(rendered, read="fabric")
    if len(rendered_statements) != 1 or rendered_statements[0] is None:
        raise DialectError("SQL must render to exactly one statement for 'fabric'.")
    _guard_fabric_rendered(rendered_statements[0], exp, rendered=True, derived_metrics=derived_metrics)
    return rendered


def render(sql: str, target: str) -> str:
    """Render one statement; Databricks preserves the source byte for byte."""
    return _render(sql, target, division_marker=None)


def _render(sql: str, target: str, *, division_marker: str | None, derived_metrics: bool = False) -> str:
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
            return _render_fabric(source, sqlglot, exp, ErrorLevel, derived_metrics)
        except DialectError:
            raise
        except Exception:
            pass
        raise DialectError("SQL cannot be rendered for 'fabric'.") from None
    try:
        if division_marker:
            # Only calc emits this per-compilation function. Nested calls are
            # replaced from the leaves up, preserving the surrounding Spark AST.
            parsed = sqlglot.parse(source, read="spark")
            if len(parsed) != 1 or parsed[0] is None:
                raise DialectError("SQL must render to exactly one statement.")
            calls = list(parsed[0].find_all(exp.Anonymous))
            for call in reversed(calls):
                if call.name.lower() == division_marker:
                    left, right = call.expressions
                    call.replace(exp.Div(this=left, expression=right, typed=False, safe=False))
            return parsed[0].sql(target, unsupported_level=ErrorLevel.RAISE, identify=target == "snowflake")
        statements = sqlglot.transpile(
            source, read="spark", write=target, unsupported_level=ErrorLevel.RAISE,
            identify=target == "snowflake",
        )
    except SqlglotError as exc:
        raise DialectError(f"SQL cannot be rendered for '{target}'.") from exc
    if len(statements) != 1 or not statements[0]:
        raise DialectError("SQL must render to exactly one statement.")
    return statements[0]
