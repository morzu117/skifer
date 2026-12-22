"""SQL capabilities default to conditional outside Databricks.

DuckDB support is explicitly promoted by executed parity (46.3); Snowflake
parity remains pending (46.6).
Fabric has motivated refusals and conditional boundaries (48.2), but no
capability is supported before executed Warehouse parity.
"""

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Literal


@dataclass(frozen=True)
class Supported:
    kind: Literal["supported"] = field(default="supported", init=False)
    reason: str = field(default="", init=False)


@dataclass(frozen=True)
class Conditional:
    reason: str
    kind: Literal["conditional"] = field(default="conditional", init=False)


@dataclass(frozen=True)
class Refused:
    reason: str
    kind: Literal["refused"] = field(default="refused", init=False)


Status = Supported | Conditional | Refused

# Deliberately enumerated, not generated from op_catalog: adding a language
# operation must fail the drift guard until its capability is declared here.
_KEYS = frozenset({
    "window:row_number", "op:calendar_period", "cast:date_identity",
    "op:calc", "op:bool", "calc:division",
    "filter:is_null", "filter:is_not_null", "filter:equals", "filter:not_equals",
    "filter:greater_than", "filter:less_than", "filter:greater_than_equal",
    "filter:less_than_equal", "filter:in", "filter:not_in", "filter:between",
    "filter:not_between", "filter:contains", "filter:not_contains",
    "filter:starts_with", "filter:ends_with", "filter:like", "filter:not_like", "filter:sql",
    "op:cast", "op:upper", "op:lower", "op:trim", "op:length", "op:split",
    "op:substring", "op:round", "op:abs", "op:ceil", "op:to_date", "op:nvl",
    "op:coalesce", "op:lit", "op:expr", "op:col", "op:when", "op:then", "op:else",
    "agg:sum", "agg:avg", "agg:min", "agg:max", "agg:count", "agg:count_distinct",
    "agg:sum_distinct", "agg:approx_count_distinct", "agg:stddev", "agg:variance",
    "agg:first", "agg:last",
    "join:inner", "join:left", "join:right", "join:full", "join:cross",
    "join:left_semi", "join:left_anti", "join:composite_keys", "join:cardinality_check",
    # Plan 47.5 — value-conditioned keys: emitted from a filter *value*, not from
    # op_catalog, so they live in their own `literal:` space.
    "literal:decimal_text", "literal:like_backslash",
})

# Only these explicitly named keys have unconditional executed parity evidence.
_DUCKDB_PROVEN = frozenset({
    "window:row_number", "op:calendar_period", "cast:date_identity",
    "op:calc", "op:bool",
    "filter:is_null", "filter:is_not_null", "filter:equals", "filter:not_equals",
    "filter:greater_than", "filter:less_than", "filter:greater_than_equal",
    "filter:less_than_equal", "filter:in", "filter:not_in", "filter:between",
    "filter:not_between", "filter:contains", "filter:not_contains",
    "filter:starts_with", "filter:ends_with", "filter:like", "filter:not_like",
    "op:upper", "op:lower", "op:trim", "op:length", "op:substring",
    "op:abs", "op:ceil", "op:nvl", "op:coalesce", "op:lit", "op:col",
    "op:when", "op:then", "op:else",
    "agg:sum", "agg:min", "agg:max", "agg:count", "agg:count_distinct",
    "agg:sum_distinct", "agg:stddev", "agg:variance",
    "join:inner", "join:left", "join:right", "join:full", "join:cross",
    "join:left_semi", "join:left_anti", "join:composite_keys", "join:cardinality_check",
})

_matrix: dict[str, dict[str, Status]] = {
    "databricks": {key: Supported() for key in _KEYS},
    "duckdb": {key: Conditional("parity not executed for this key (Plan 46.3)") for key in _KEYS},
    "snowflake": {key: Conditional("parity not executed against a Snowflake account") for key in _KEYS},
    "fabric": {key: Conditional("parity not executed against a Fabric Warehouse") for key in _KEYS},
}
for _target in ("fabric", "snowflake"):
    _matrix[_target]["cast:date_identity"] = Supported()
for _key in _DUCKDB_PROVEN:
    _matrix["duckdb"][_key] = Supported()
for _target in ("duckdb", "snowflake"):
    for _key in ("filter:sql", "op:expr"):
        _matrix[_target][_key] = Refused(
            "raw SQL fragments are authored in Spark SQL and are not rendered for another target"
        )
    _matrix[_target]["op:split"] = Conditional(
        "Spark split() takes a regex, the target splits on a literal separator"
    )
    _matrix[_target]["op:to_date"] = Conditional(
        "date format strings differ between Spark and the target"
    )
    _matrix[_target]["op:cast"] = Conditional(
        "type names are rendered by sqlglot; cast failure semantics are unverified until parity (Plan 46.6)"
    )
    # Plan 47.5 — divergences measured on executed Spark + DuckDB (R5), pinned by
    # tests/parity/test_divergences.py.
    _matrix[_target]["literal:decimal_text"] = Conditional(
        "compared to an integer column, Spark (ANSI) raises and the target rounds"
    )
    _matrix[_target]["literal:like_backslash"] = Refused(
        "'\\' is a LIKE escape on Spark and a literal character on the target"
    )
for _key in ("agg:first", "agg:last"):
    _matrix["snowflake"][_key] = Refused(
        "non-deterministic without ORDER BY; no portable equivalent"
    )
for _key in ("join:left_semi", "join:left_anti"):
    _matrix["snowflake"][_key] = Refused("no SEMI/ANTI JOIN syntax on this target")

_matrix["duckdb"]["calc:division"] = Conditional(
    "fractional parity for nonzero divisors; DuckDB uses IEEE infinity/NaN at zero and Spark ANSI raises"
)
_matrix["duckdb"]["op:cast"] = Conditional(
    'TRY_CAST on DuckDB: a double->int cast truncates on Spark but rounds on DuckDB, and an '
    'unconvertible value raises on Spark (ANSI) but yields NULL on DuckDB; parity proven for '
    'casts only (numeric text->double, integer->string, decimal->double)'
)
_matrix["duckdb"]["op:round"] = Conditional(
    'parity proven on DECIMAL; on DOUBLE, DuckDB 2 rounds the binary value '
    '(ROUND(2.675::DOUBLE, 2) = 2.67) while Spark rounds its decimal representation (2.68)'
)
_matrix["duckdb"]["op:split"] = Conditional(
    'both engines split on a regex (Spark split, DuckDB str_split_regex) and sqlglot shifts the '
    '0-based index; parity proven for a literal separator only, Java and RE2 regex syntax diverge '
    'beyond that'
)
_matrix["duckdb"]["op:to_date"] = Conditional(
    'sqlglot translates Java date tokens to strptime; parity proven for yyyy-MM-dd and dd/MM/yyyy '
    'only'
)
_matrix["duckdb"]["agg:avg"] = Conditional(
    'AVG over DECIMAL yields DECIMAL(p+4,s+4) on Spark and DOUBLE on DuckDB; parity proven over '
    'DOUBLE inputs only'
)
_matrix["duckdb"]["agg:first"] = Conditional(
    'order-dependent without ORDER BY; parity proven only when every group holds a single non-null '
    'distinct value'
)
_matrix["duckdb"]["agg:last"] = Conditional(
    'order-dependent without ORDER BY; parity proven only when every group holds a single non-null '
    'distinct value'
)
_matrix["duckdb"]["agg:approx_count_distinct"] = Conditional(
    'approximate algorithms differ by engine; parity proven exact on the canonical dataset '
    '(at most 2 distinct values per group on the canonical dataset)'
)

# Plan 48.2 — reviewed T-SQL boundaries, still without executed Warehouse parity.
# HAVING over a measure alias is refused by the fabric render guard; no capability
# key covers HAVING — pending decision.
for _key in ("filter:sql", "op:expr"):
    _matrix["fabric"][_key] = Refused(
        "raw SQL fragments are authored in Spark SQL and are not rendered for another target"
    )
_matrix["fabric"]["op:bool"] = Conditional(
    "T-SQL has no BOOLEAN type; boolean literals render as CAST(1 AS BIT) or CAST(0 AS BIT)"
)
_matrix["fabric"]["calc:division"] = Refused("T-SQL integer division truncates when both operands are integers")
_matrix["fabric"]["op:split"] = Refused(
    "T-SQL has no indexable SPLIT scalar function; STRING_SPLIT is a table-valued function"
)
_matrix["fabric"]["op:to_date"] = Refused(
    "sqlglot renders every Skifer to_date format through STR_TO_TIME, which the Fabric guard refuses"
)
for _key in ("agg:first", "agg:last"):
    _matrix["fabric"][_key] = Refused(
        "T-SQL has no FIRST/LAST aggregate, and the result would be non-deterministic without ORDER BY"
    )
_matrix["fabric"]["literal:like_backslash"] = Refused(
    "'\\' is a LIKE escape on Spark and a literal character on the target"
)

_matrix["fabric"]["op:cast"] = Conditional(
    "TRY_CAST returns NULL where Spark ANSI raises; sqlglot maps type names, and the Fabric guard "
    "refuses DECIMAL or BINARY without parameters"
)
_matrix["fabric"]["op:length"] = Conditional(
    "T-SQL LEN ignores trailing spaces"
)
_matrix["fabric"]["op:round"] = Conditional(
    "Spark rounds a DOUBLE half-up on its decimal representation; T-SQL ROUND over FLOAT "
    "operates on the binary floating-point value"
)
_matrix["fabric"]["agg:avg"] = Conditional(
    "T-SQL AVG over an integer expression returns an integer"
)
_matrix["fabric"]["agg:sum"] = Conditional(
    "T-SQL SUM over an INT expression returns INT and raises on overflow; Spark returns BIGINT"
)
_matrix["fabric"]["literal:decimal_text"] = Conditional(
    "T-SQL type precedence implicitly converts decimal-looking text according to the compared column type"
)
_matrix["fabric"]["op:substring"] = Conditional(
    "in T-SQL, a start less than or equal to 0 does not follow Spark semantics: Spark treats 0 "
    "as 1 and a negative start from the end; the Fabric guard therefore requires a literal "
    "start greater than or equal to 1"
)
for _key in (
    "filter:like", "filter:not_like", "filter:contains", "filter:not_contains",
    "filter:starts_with", "filter:ends_with",
):
    _matrix["fabric"][_key] = Conditional(
        "only '[' opens a T-SQL LIKE character class; the Fabric guard also refuses ']' and "
        "'\\' conservatively because Spark patterns are not portable"
    )
for _key in (
    "filter:equals", "filter:not_equals", "filter:greater_than", "filter:less_than",
    "filter:greater_than_equal", "filter:less_than_equal", "filter:in", "filter:not_in",
    "filter:between", "filter:not_between",
):
    _matrix["fabric"][_key] = Conditional(
        "T-SQL pads the shorter string with trailing spaces before string comparisons"
    )
_matrix["snowflake"]["window:row_number"] = Supported()
_matrix["fabric"]["window:row_number"] = Conditional(
    "T-SQL range dans la même partition deux clés texte qui ne diffèrent que par des espaces finales"
)
_matrix["fabric"]["agg:count_distinct"] = Conditional(
    "T-SQL COUNT(DISTINCT ...) treats values differing only by trailing spaces as equal"
)
_matrix["fabric"]["agg:approx_count_distinct"] = Conditional(
    "APPROX_COUNT_DISTINCT uses an engine-specific approximate algorithm"
)
for _key in ("join:right", "join:full"):
    _matrix["fabric"][_key] = Conditional(
        "same-named keys emit USING and are refused by the Fabric guard; differently named keys emit ON"
    )
for _key in ("join:inner", "join:left"):
    _matrix["fabric"][_key] = Conditional(
        "ON supports different key names and simple composite-key projections; other USING joins are refused"
    )
_matrix["fabric"]["join:left_semi"] = Conditional(
    "same-named keys emit USING and are refused by the Fabric guard; differently named keys render as WHERE EXISTS"
)
_matrix["fabric"]["join:left_anti"] = Conditional(
    "same-named keys emit USING and are refused by the Fabric guard; differently named keys render as WHERE NOT EXISTS"
)
_matrix["fabric"]["join:cross"] = Conditional(
    "sqlglot renders a keyless cross join as CROSS JOIN, without executed Warehouse parity"
)
MATRIX = MappingProxyType({
    target: MappingProxyType(entries) for target, entries in _matrix.items()
})
del _matrix


def capability(target: str, key: str) -> Status:
    """Look up a declared capability; unknown targets and keys never default."""
    if target not in MATRIX:
        raise KeyError(f"Unknown capability target: {target!r}")
    if key not in MATRIX[target]:
        raise KeyError(f"Unknown capability key {key!r} for target {target!r}")
    return MATRIX[target][key]
