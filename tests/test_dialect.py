"""Pure rendering checks; execution/parity belong to separate tests."""

import sys

import pytest
import sqlglot

from skifer.core.dialect import FABRIC_ALLOWED_CAST_TYPES, DialectError, render


SQL = """SELECT `o`.`country` AS `country`,
CASE WHEN `o`.`amount` BETWEEN 1 AND 10 THEN 'small' ELSE 'big' END AS `band`,
COUNT(DISTINCT `o`.`id`) AS `orders`
FROM `orders` AS `o` LEFT JOIN `customers` AS `c` ON `o`.`id` = `c`.`id`
WHERE `o`.`country` LIKE 'F%' AND `c`.`region` IN ('EU', 'US')
GROUP BY `o`.`country`, CASE WHEN `o`.`amount` BETWEEN 1 AND 10 THEN 'small' ELSE 'big' END
HAVING COUNT(DISTINCT `o`.`id`) > 0"""


def test_databricks_is_byte_identity():
    sql = " \n" + SQL + ";\n"
    assert render(sql, "databricks") == sql


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_render_quoted_select(target):
    out = render(SQL, target)
    assert '`' not in out
    assert '"country"' in out
    parsed = sqlglot.parse_one(out, read=target)
    assert parsed is not None
    for fragment in ("LIKE", " IN ", "BETWEEN", "CASE WHEN", "COUNT(DISTINCT", "GROUP BY", "HAVING", "LEFT JOIN"):
        assert fragment in out


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_doubled_quote_literal_preserves_value(target):
    out = render("SELECT 'O''Brien' AS `name`", target)
    parsed = sqlglot.parse_one(out, read=target)
    assert parsed.find(sqlglot.exp.Literal).this == "O'Brien"


def test_unknown_target():
    with pytest.raises(DialectError, match="oracle"):
        render("SELECT 1", "oracle")


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_missing_sqlglot(monkeypatch, target):
    monkeypatch.setitem(sys.modules, "sqlglot", None)
    with pytest.raises(DialectError, match=r"skifer\[dialects\]"):
        render("SELECT 1", target)
    assert render("SELECT 1", "databricks") == "SELECT 1"


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_two_statements_refused(target):
    with pytest.raises(DialectError, match="exactly one statement"):
        render("SELECT 1; SELECT 2", target)


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
@pytest.mark.parametrize("literal,value", [
    ("''", ""), ("''''", "'"), ("'a''b'", "a'b"), ("'''x'", "'x"),
])
def test_literal_boundaries_preserve_value(target, literal, value):
    out = render(f"SELECT {literal} AS a", target)
    assert sqlglot.parse_one(out, read=target).find(sqlglot.exp.Literal).this == value


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_quote_in_backticked_identifier_is_not_a_literal(target):
    out = render("SELECT `prix d'achat` AS a FROM `t` WHERE `x` = 'y'", target)
    assert '"prix d\'achat"' in out
    parsed = sqlglot.parse_one(out, read=target)
    assert parsed.find(sqlglot.exp.Column).name == "prix d'achat"
    assert parsed.find(sqlglot.exp.Literal).this == "y"


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_trailing_backslash_literal(target):
    from skifer.core.sql_compiler import sql_literal

    value = "a\\"
    out = render(f"SELECT {sql_literal(value)} AS a", target)
    assert sqlglot.parse_one(out, read=target).find(sqlglot.exp.Literal).this == value


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_invalid_sql_raises_dialect_error(target):
    from sqlglot.errors import SqlglotError

    with pytest.raises(DialectError) as raised:
        render("SELECT FROM WHERE", target)
    assert isinstance(raised.value.__cause__, SqlglotError)


@pytest.mark.parametrize("target", ["duckdb", "snowflake"])
def test_unsupported_rendering_raises_with_cause(monkeypatch, target):
    from sqlglot.errors import ErrorLevel, UnsupportedError

    error = UnsupportedError("x")

    def unsupported(*args, **kwargs):
        assert kwargs["unsupported_level"] is ErrorLevel.RAISE
        raise error

    monkeypatch.setattr(sqlglot, "transpile", unsupported)
    with pytest.raises(DialectError) as raised:
        render("SELECT 1", target)
    assert raised.value.__cause__ is error


def _quoted_snowflake_ast(sql):
    tree = sqlglot.parse_one(sql, read="snowflake")
    identifiers = list(tree.find_all(sqlglot.exp.Identifier))
    assert identifiers
    assert all(identifier.args.get("quoted") for identifier in identifiers)
    return tree


def test_snowflake_preserves_authored_case_and_other_targets():
    sql = "SELECT UPPER(country) AS Country, amount * 2 AS Doubled FROM Db.Sales.Orders"
    assert render(sql, "databricks") == sql
    assert render(sql, "duckdb") == sql
    out = render(sql, "snowflake")
    assert out == (
        'SELECT UPPER("country") AS "Country", "amount" * 2 AS "Doubled" '
        'FROM "Db"."Sales"."Orders"'
    )
    _quoted_snowflake_ast(out)


def test_snowflake_pipeline_identifiers():
    from skifer.core.ir import parse_to_ir
    from skifer.core.schema_loader import parse_schema
    from skifer.core.sql_compiler import compile_select

    parsed = parse_to_ir(parse_schema("""
        tables: [{name: Db.Sales.Orders, alias: Ord}]
        select_final: [[country, Country, [upper]]]
        where: ["amount:greater_than:2"]
    """))
    tree = _quoted_snowflake_ast(compile_select(parsed, dialect="snowflake"))
    assert {table.name for table in tree.find_all(sqlglot.exp.Table)} == {"Orders", "Ord"}
    assert tree.find(sqlglot.exp.Upper).this.name == "country"


@pytest.mark.parametrize("expression,node,column", [
    ("UPPER(country)", sqlglot.exp.Upper, "country"),
    ("amount * 2", sqlglot.exp.Mul, "amount"),
])
def test_snowflake_semantic_expressions(expression, node, column):
    from skifer.semantic.resolver import QueryResolver, SemanticQuery

    model = {
        "key": "orders", "table": "Db.Sales.Orders",
        "dimensions": [{"name": "Computed", "sql": expression, "type": "string"}],
        "metrics": [{"name": "Revenue", "sql": "amount", "type": "sum"}],
    }
    query = SemanticQuery("orders", metrics=["Revenue"], group_by=["Computed"],
                          filters=[{"column": "Computed", "operator": "eq", "value": "FR"}])
    out = QueryResolver(dialect="snowflake").resolve(query, model, None).full_sql
    tree = _quoted_snowflake_ast(out)
    assert tree.find(node).find(sqlglot.exp.Column).name == column
    assert tree.find(sqlglot.exp.Table).name == "Orders"
    assert tree.find(sqlglot.exp.Where) is not None


@pytest.mark.parametrize("sql,expected", [
    (
        "SELECT amount AS Total FROM orders ORDER BY total",
        'SELECT "amount" AS "Total" FROM "orders" ORDER BY "total" NULLS FIRST',
    ),
    (
        "SELECT Country, sum(amount) AS s FROM orders GROUP BY country",
        'SELECT "Country", SUM("amount") AS "s" FROM "orders" GROUP BY "country"',
    ),
])
def test_snowflake_identifier_case_known_limit(sql, expected):
    # Known limit: identifier case must be consistent throughout YAML targeting
    # Snowflake; quoting preserves distinct Total/total and Country/country names.
    assert render(sql, "snowflake") == expected


def test_snowflake_current_functions_and_bare_localtimestamp():
    assert render("SELECT current_date, current_timestamp, localtimestamp", "snowflake") == (
        'SELECT CURRENT_DATE, CURRENT_TIMESTAMP(), "localtimestamp"'
    )


def test_snowflake_stars_remain_unquoted():
    assert render("SELECT *, o.*, COUNT(*) FROM orders AS o", "snowflake") == (
        'SELECT *, "o".*, COUNT(*) FROM "orders" AS "o"'
    )


def test_fabric_reference_select_is_bracketed_and_reparsable():
    out = render(SQL, "fabric")
    assert out == (
        "SELECT [o].[country] AS [country], CASE WHEN [o].[amount] BETWEEN 1 AND 10 "
        "THEN 'small' ELSE 'big' END AS [band], COUNT_BIG(DISTINCT [o].[id]) AS "
        "[orders] FROM [orders] AS [o] LEFT JOIN [customers] AS [c] ON [o].[id] = "
        "[c].[id] WHERE [o].[country] LIKE 'F%' AND [c].[region] IN ('EU', 'US') "
        "GROUP BY [o].[country], CASE WHEN [o].[amount] BETWEEN 1 AND 10 THEN 'small' "
        "ELSE 'big' END HAVING COUNT_BIG(DISTINCT [o].[id]) > 0"
    )
    assert sqlglot.parse_one(out, read="fabric") is not None


def test_fabric_doubled_quote_literal_preserves_value():
    out = render("SELECT 'O''Brien' AS `name`", "fabric")
    parsed = sqlglot.parse_one(out, read="fabric")
    assert parsed.find(sqlglot.exp.Literal).this == "O'Brien"


def test_fabric_missing_sqlglot_names_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "sqlglot", None)
    with pytest.raises(DialectError, match=r"skifer\[dialects\]"):
        render("SELECT 1", "fabric")


def test_fabric_two_statements_are_refused():
    with pytest.raises(DialectError, match="exactly one statement"):
        render("SELECT 1; SELECT 2", "fabric")


def _compile_fabric_yaml(schema):
    from skifer.core.ir import parse_to_ir
    from skifer.core.schema_loader import parse_schema
    from skifer.core.sql_compiler import compile_select

    return compile_select(parse_to_ir(parse_schema(schema)), dialect="fabric")


def test_fabric_yaml_refuses_like_pattern_with_tsql_character_class():
    from skifer.core.sql_compiler import SqlCompilationError

    with pytest.raises(SqlCompilationError, match="LIKE pattern") as raised:
        _compile_fabric_yaml("""
            tables: [{name: products, alias: p, filter: ["sku:contains:[x]"]}]
            select_final: [[sku, sku]]
        """)
    assert "[x]" not in str(raised.value)


def test_fabric_yaml_accepts_literal_starts_with_pattern():
    assert _compile_fabric_yaml("""
        tables: [{name: products, alias: p, filter: ["sku:starts_with:AB"]}]
        select_final: [[sku, sku]]
    """) == (
        "WITH [p] AS (SELECT * FROM [products] WHERE [sku] LIKE 'AB%') "
        "SELECT [sku] AS [sku] FROM [p]"
    )


@pytest.mark.parametrize(
    "predicate",
    [
        "sku LIKE other_pattern",
        "sku LIKE '%[x]%'",
        "sku NOT LIKE '%x]%'",
        r"sku LIKE '%x\%'",
    ],
)
def test_fabric_refuses_nonliteral_or_semantically_different_like_patterns(predicate):
    with pytest.raises(DialectError, match="LIKE pattern") as raised:
        render(f"SELECT sku FROM products WHERE {predicate}", "fabric")
    assert predicate not in str(raised.value)


def test_fabric_refuses_explicit_like_escape():
    with pytest.raises(DialectError, match="LIKE ESCAPE"):
        render("SELECT sku FROM products WHERE sku LIKE 'AB!%' ESCAPE '!'", "fabric")


def test_fabric_yaml_refuses_zero_substring_start():
    from skifer.core.sql_compiler import SqlCompilationError

    with pytest.raises(SqlCompilationError, match="SUBSTRING start"):
        _compile_fabric_yaml("""
            tables: [{name: products, alias: p}]
            select_final: [[sku, s, ["substring:0,2"]]]
        """)


def test_fabric_yaml_accepts_one_based_literal_substrings():
    assert _compile_fabric_yaml("""
        tables: [{name: products, alias: p}]
        select_final:
          - [sku, prefix, ["substring:1,2"]]
          - [sku, middle, ["substring:4,3"]]
    """) == (
        "WITH [p] AS (SELECT * FROM [products]) SELECT "
        "SUBSTRING([sku], 1, 2) AS [prefix], "
        "SUBSTRING([sku], 4, 3) AS [middle] FROM [p]"
    )


def test_fabric_substring_accepts_zero_literal_length():
    assert render("SELECT SUBSTRING(a, 1, 0) FROM t", "fabric") == (
        "SELECT SUBSTRING([a], 1, 0) FROM [t]"
    )


@pytest.mark.parametrize(
    ("sql", "parameter"),
    [
        ("SELECT SUBSTRING(a, start_at, 2) FROM t", "start"),
        ("SELECT SUBSTRING(a, 1, size) FROM t", "length"),
        ("SELECT SUBSTRING(a, 1, -1) FROM t", "length"),
    ],
)
def test_fabric_substring_requires_bounded_integer_literals(sql, parameter):
    with pytest.raises(DialectError, match=f"SUBSTRING {parameter}"):
        render(sql, "fabric")


def test_fabric_rendered_output_must_also_be_exactly_one_statement(monkeypatch):
    original_parse = sqlglot.parse

    def parse_with_injected_second_statement(sql, *args, **kwargs):
        statements = original_parse(sql, *args, **kwargs)
        if kwargs.get("read") == "fabric":
            statements.extend(original_parse("SELECT 2", read="fabric"))
        return statements

    monkeypatch.setattr(sqlglot, "parse", parse_with_injected_second_statement)
    with pytest.raises(DialectError, match="exactly one statement"):
        render("SELECT 1", "fabric")


def test_fabric_name_only_function_corrections():
    assert render(
        "SELECT VARIANCE(`x`) AS `v`, APPROX_COUNT_DISTINCT(`x`) AS `n` FROM `t`",
        "fabric",
    ) == "SELECT VAR([x]) AS [v], APPROX_COUNT_DISTINCT([x]) AS [n] FROM [t]"


def test_fabric_name_correction_refuses_extra_arguments_without_losing_them():
    with pytest.raises(DialectError, match="APPROX_COUNT_DISTINCT") as raised:
        render("SELECT approx_count_distinct(x, 0.01) FROM t", "fabric")
    assert "0.01" not in str(raised.value)
    assert "extra arguments" in str(raised.value)


@pytest.mark.parametrize(
    ("sql", "construction"),
    [
        ("OPTIMIZE private_table", "Command"),
        ("VACUUM private_table", "Command"),
        ("INSERT INTO private_table SELECT 1", "Insert"),
        ("DROP TABLE private_table", "Drop"),
    ],
)
def test_fabric_root_must_be_a_query(sql, construction):
    with pytest.raises(DialectError, match=construction) as raised:
        render(sql, "fabric")
    assert "private_table" not in str(raised.value)
    assert "'fabric'" in str(raised.value)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT a FROM t", "SELECT [a] FROM [t]"),
        (
            "SELECT a FROM t UNION ALL SELECT a FROM u",
            "SELECT [a] FROM [t] UNION ALL SELECT [a] FROM [u]",
        ),
        (
            "SELECT a FROM t INTERSECT SELECT a FROM u",
            "SELECT [a] FROM [t] INTERSECT SELECT [a] FROM [u]",
        ),
        (
            "SELECT a FROM t EXCEPT SELECT a FROM u",
            "SELECT [a] FROM [t] EXCEPT SELECT [a] FROM [u]",
        ),
    ],
)
def test_fabric_query_roots_are_accepted(sql, expected):
    assert render(sql, "fabric") == expected


@pytest.mark.parametrize(
    ("sql", "construction"),
    [
        (
            "SELECT a FROM t EXCEPT ALL SELECT a FROM u",
            "EXCEPT ALL",
        ),
        (
            "SELECT a FROM t INTERSECT ALL SELECT a FROM u",
            "INTERSECT ALL",
        ),
        (
            "SELECT a FROM t UNION BY NAME SELECT a FROM u",
            "UNION BY NAME",
        ),
        (
            "SELECT a FROM t UNION ALL BY NAME SELECT a FROM u",
            "UNION BY NAME",
        ),
    ],
)
def test_fabric_refuses_unsupported_set_operation_variants(sql, construction):
    with pytest.raises(DialectError, match=construction):
        render(sql, "fabric")


@pytest.mark.parametrize(
    ("sql", "function_name"),
    [
        ("SELECT REGEXP_SPLIT(`sku`, '-') FROM `t`", "REGEXP_SPLIT"),
        ("SELECT TO_DATE(`d`, 'yyyy-MM-dd') FROM `t`", "STR_TO_TIME"),
        ("SELECT MYSTERY(`x`) FROM `t`", "MYSTERY"),
    ],
)
def test_fabric_closed_guard_refuses_unknown_functions(sql, function_name):
    with pytest.raises(DialectError, match=function_name):
        render(sql, "fabric")


def test_fabric_closed_guard_refuses_array_index():
    with pytest.raises(DialectError, match="array index"):
        render("SELECT `values`[0] FROM `t`", "fabric")


def test_fabric_closed_guard_refuses_using():
    with pytest.raises(DialectError, match="USING"):
        render("SELECT * FROM `left` JOIN `right` USING (`id`)", "fabric")


def test_fabric_closed_guard_refuses_natural_join():
    with pytest.raises(DialectError, match="NATURAL JOIN"):
        render("SELECT a FROM t NATURAL JOIN u", "fabric")


@pytest.mark.parametrize(
    ("argument", "value", "message"),
    [("kind", "SEMI", "JOIN kind"), ("side", "MIDDLE", "JOIN side")],
)
def test_fabric_join_arguments_are_closed_on_rendered_tree(
    monkeypatch, argument, value, message
):
    original_parse = sqlglot.parse

    def parse_with_unsupported_join_argument(sql, *args, **kwargs):
        statements = original_parse(sql, *args, **kwargs)
        if kwargs.get("read") == "fabric":
            statements[0].find(sqlglot.exp.Join).set(argument, value)
        return statements

    monkeypatch.setattr(sqlglot, "parse", parse_with_unsupported_join_argument)
    with pytest.raises(DialectError, match=message):
        render("SELECT * FROM a JOIN b ON a.id = b.id", "fabric")


@pytest.mark.parametrize("type_sql", ["ARRAY<INT>", "MAP<STRING,INT>", "STRUCT<x:INT>"])
def test_fabric_closed_guard_refuses_nested_cast_types(type_sql):
    with pytest.raises(DialectError, match=r"data type (ARRAY|MAP|STRUCT)"):
        render(f"SELECT CAST(a AS {type_sql}) FROM t", "fabric")


@pytest.mark.parametrize(
    ("source_type", "target_type"),
    [
        ("STRING", "VARCHAR"),
        ("VARCHAR(12)", "VARCHAR"),
        ("INT", "INT"),
        ("BIGINT", "BIGINT"),
        ("SMALLINT", "SMALLINT"),
        ("TINYINT", "SMALLINT"),
        ("DOUBLE", "FLOAT"),
        ("REAL", "FLOAT"),
        ("DECIMAL(10,2)", "DECIMAL"),
        ("BOOLEAN", "BIT"),
        ("DATE", "DATE"),
        ("TIMESTAMP", "DATETIME2"),
        ("BINARY(10)", "BINARY"),
    ],
)
def test_fabric_closed_guard_accepts_compiler_scalar_cast_types(
    source_type, target_type
):
    rendered = render(f"SELECT CAST(a AS {source_type}) FROM t", "fabric")
    data_type = sqlglot.parse_one(rendered, read="fabric").find(sqlglot.exp.DataType)
    assert data_type.this.name == target_type
    assert target_type in FABRIC_ALLOWED_CAST_TYPES


def test_fabric_closed_guard_refuses_invalid_decimal_bounds_without_value():
    with pytest.raises(DialectError, match="DECIMAL cast parameters") as raised:
        render("SELECT CAST(a AS DECIMAL(99, 2)) FROM private_table", "fabric")
    assert "99" not in str(raised.value)
    assert "private_table" not in str(raised.value)


@pytest.mark.parametrize("type_sql", ["DECIMAL", "BINARY"])
def test_fabric_closed_guard_refuses_unbounded_types(type_sql):
    with pytest.raises(DialectError, match=rf"{type_sql} cast parameters"):
        render(f"SELECT CAST(a AS {type_sql}) FROM private_table", "fabric")


def test_fabric_closed_guard_preserves_bounded_decimal_and_binary_parameters():
    assert render(
        "SELECT CAST(a AS DECIMAL(10,2)), CAST(b AS BINARY(16)) FROM t", "fabric"
    ) == (
        "SELECT TRY_CAST([a] AS DECIMAL(10, 2)), "
        "TRY_CAST([b] AS BINARY(16)) FROM [t]"
    )


def test_fabric_var_is_only_allowed_in_varchar_max_type_parameter():
    with pytest.raises(DialectError, match="Var") as raised:
        render("SELECT $private_parameter", "fabric")
    assert "private_parameter" not in str(raised.value)
    assert render("SELECT CAST(a AS STRING) FROM t", "fabric") == (
        "SELECT TRY_CAST([a] AS VARCHAR(MAX)) FROM [t]"
    )


def test_fabric_aggregate_distinct_accepts_exactly_one_expression():
    with pytest.raises(DialectError, match="aggregate DISTINCT arity"):
        render("SELECT COUNT(DISTINCT a, b) FROM t", "fabric")
    assert render("SELECT COUNT(DISTINCT a) FROM t", "fabric") == (
        "SELECT COUNT_BIG(DISTINCT [a]) FROM [t]"
    )


def test_fabric_closed_guard_refuses_interval():
    with pytest.raises(DialectError, match="INTERVAL"):
        render("SELECT d + INTERVAL 1 DAY FROM t", "fabric")


def test_fabric_closed_guard_refuses_ilike():
    with pytest.raises(DialectError, match="ILIKE"):
        render("SELECT a FROM t WHERE a ILIKE 'x%'", "fabric")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT a > 1 AS flag FROM t",
        "SELECT CASE WHEN a > 1 THEN b > 2 ELSE c END FROM t",
        "SELECT CASE WHEN a > 1 THEN b ELSE c > 2 END FROM t",
        "SELECT COALESCE(a > 1, 0) FROM t",
    ],
)
def test_fabric_closed_guard_refuses_predicates_in_value_positions(sql):
    with pytest.raises(DialectError, match="predicate in value position"):
        render(sql, "fabric")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * EXCEPT (a) FROM t",
        "SELECT * REPLACE (a + 1 AS a) FROM t",
    ],
)
def test_fabric_closed_guard_refuses_star_modifiers(sql):
    with pytest.raises(DialectError, match="star EXCEPT/REPLACE"):
        render(sql, "fabric")


def test_fabric_closed_guard_refuses_group_by_all():
    with pytest.raises(DialectError, match="GROUP BY ALL"):
        render("SELECT a, COUNT(*) FROM t GROUP BY ALL", "fabric")


def test_fabric_closed_guard_refuses_lambda():
    with pytest.raises(DialectError, match="lambda"):
        render("SELECT TRANSFORM(a, x -> x + 1) FROM t", "fabric")


@pytest.mark.parametrize("function_name", ["FIRST", "LAST"])
def test_fabric_closed_guard_refuses_first_and_last(function_name):
    with pytest.raises(DialectError, match=function_name):
        render(f"SELECT {function_name}(`x`) FROM `t`", "fabric")


def test_fabric_closed_guard_refuses_having_select_alias_case_insensitively():
    with pytest.raises(DialectError, match="HAVING"):
        render(
            "SELECT COUNT_BIG(`x`) AS `Counted` FROM `t` HAVING `counted` > 1",
            "fabric",
        )


def test_fabric_closed_guard_accepts_having_aggregate_expression():
    assert render(
        "SELECT COUNT_BIG(`x`) AS `n` FROM `t` HAVING COUNT_BIG(`x`) > 1",
        "fabric",
    ) == "SELECT COUNT_BIG([x]) AS [n] FROM [t] HAVING COUNT_BIG([x]) > 1"


def test_fabric_closed_guard_accepts_qualified_column_in_having():
    assert render(
        "SELECT o.country AS country, COUNT(*) AS n FROM t AS o "
        "GROUP BY o.country HAVING o.country = 'FR'",
        "fabric",
    ) == (
        "SELECT [o].[country] AS [country], COUNT_BIG(*) AS [n] FROM [t] AS [o] "
        "GROUP BY [o].[country] HAVING [o].[country] = 'FR'"
    )


def test_fabric_closed_guard_refuses_having_alias_in_subquery():
    with pytest.raises(DialectError, match="HAVING"):
        render(
            "SELECT * FROM (SELECT o.country AS country, COUNT(*) AS n FROM t AS o "
            "GROUP BY o.country HAVING n > 1) AS grouped",
            "fabric",
        )


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT ROUND(a) FROM t",
        "SELECT SUBSTRING(a, 2) FROM t",
    ],
)
def test_fabric_closed_guard_refuses_invalid_function_arity(sql):
    with pytest.raises(DialectError, match="unsupported arity"):
        render(sql, "fabric")


def test_fabric_closed_guard_accepts_documented_round_arities():
    assert render("SELECT ROUND(a, 2), ROUND(a, 2, 1) FROM t", "fabric") == (
        "SELECT ROUND([a], 2), ROUND([a], 2, 1) FROM [t]"
    )


def test_fabric_function_names_are_ascii_strict():
    with pytest.raises(DialectError, match="non-ASCII function name"):
        render("SELECT ı(a) FROM t", "fabric")


def test_fabric_parse_error_has_no_sqlglot_exception_chain():
    with pytest.raises(DialectError) as raised:
        render("SELECT private_value FROM WHERE", "fabric")
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True
    assert "private_value" not in str(raised.value)


@pytest.mark.parametrize("failure", [RecursionError, ValueError])
def test_fabric_unexpected_render_errors_are_sanitized(monkeypatch, failure):
    def fail_without_exposing_sql(*args, **kwargs):
        raise failure("private rendered SQL")

    monkeypatch.setattr(sqlglot, "parse", fail_without_exposing_sql)
    with pytest.raises(DialectError, match=r"^SQL cannot be rendered for 'fabric'\.$") as raised:
        render("SELECT private_source FROM private_table", "fabric")
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert raised.value.__suppress_context__ is True
    assert "private" not in str(raised.value)


def test_fabric_huge_type_parameter_error_is_sanitized():
    private_parameter = "9" * 5000
    with pytest.raises(DialectError, match=r"^SQL cannot be rendered for 'fabric'\.$") as raised:
        render(f"SELECT CAST(a AS DECIMAL({private_parameter}, 2)) FROM t", "fabric")
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert private_parameter not in str(raised.value)


def test_fabric_closed_guard_error_does_not_copy_literal():
    with pytest.raises(DialectError) as raised:
        render("SELECT MYSTERY('private-filter-value')", "fabric")
    assert "private-filter-value" not in str(raised.value)
    assert "MYSTERY" in str(raised.value)
    assert "'fabric'" in str(raised.value)


def test_fabric_closed_guard_accepts_known_function():
    assert render("SELECT UPPER(`name`) FROM `t`", "fabric") == (
        "SELECT UPPER([name]) FROM [t]"
    )


def test_fabric_identifies_reserved_aliases():
    assert render("SELECT a AS order, b AS key FROM t", "fabric") == (
        "SELECT [a] AS [order], [b] AS [key] FROM [t]"
    )


def test_fabric_semantic_single_model_exact_sql():
    from skifer.semantic.resolver import QueryResolver, SemanticQuery

    model = {
        "key": "orders",
        "table": "gold.orders",
        "dimensions": [
            {"name": "region", "sql": "region", "type": "string"},
            {"name": "product", "sql": "product", "type": "string"},
            {"name": "order_date", "sql": "order_date", "type": "date"},
        ],
        "metrics": [
            {"name": "revenue", "sql": "amount", "type": "sum"},
            {"name": "orders", "sql": "order_id", "type": "count_distinct"},
            {"name": "average", "sql": "amount", "type": "avg"},
        ],
    }
    query = SemanticQuery(
        "orders",
        metrics=["revenue", "orders", "average"],
        group_by=["region"],
        filters=[
            {"column": "region", "operator": "eq", "value": "EMEA"},
            {"column": "product", "operator": "in", "value": ["A", "B"]},
        ],
        date_from="2026-01-01",
        date_to="2026-12-31",
    )
    assert QueryResolver(dialect="fabric").resolve(query, model, "main").full_sql == (
        "SELECT [region] AS [region], SUM([amount]) AS [revenue], "
        "COUNT_BIG(DISTINCT [order_id]) AS [orders], AVG([amount]) AS [average] "
        "FROM [main].[gold].[orders] WHERE [region] = 'EMEA' AND [product] IN "
        "('A', 'B') AND [order_date] >= '2026-01-01' AND [order_date] <= "
        "'2026-12-31' GROUP BY [region]"
    )


def test_fabric_semantic_multi_model_exact_sql():
    from skifer.semantic.planner import SemanticPlanner
    from skifer.semantic.resolver import QueryResolver, SemanticQuery

    models = {
        "orders": {
            "key": "orders",
            "table": "gold.orders",
            "grain": ["order"],
            "dimensions": [{"name": "status", "sql": "status", "type": "string"}],
            "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
            "entities": [
                {"name": "order", "type": "primary", "key": "order_id"},
                {
                    "name": "customer",
                    "type": "foreign",
                    "key": ["customer_id", "customer_tenant"],
                },
            ],
            "relationships": [{
                "name": "orders_customer",
                "from_entity": "customer",
                "to_model": "customers",
                "to_entity": "customer",
                "cardinality": "many_to_one",
                "join_type": "left",
                "verified_by_contract": True,
            }],
        },
        "customers": {
            "key": "customers",
            "table": "gold.customers",
            "dimensions": [{"name": "segment", "sql": "segment", "type": "string"}],
            "metrics": [{"name": "customer_count", "sql": "customer_id", "type": "count"}],
            "entities": [{
                "name": "customer", "type": "primary", "key": ["id", "tenant"],
            }],
            "relationships": [],
        },
    }

    class Semantic:
        def __init__(self):
            self._catalog = {
                key: {
                    "key": key,
                    "dimensions": [item["name"] for item in model["dimensions"]],
                    "metrics": [item["name"] for item in model["metrics"]],
                    "entities": [item["name"] for item in model["entities"]],
                    "related_models": sorted({
                        item["to_model"] for item in model["relationships"]
                    }),
                }
                for key, model in models.items()
            }

        def _get_model(self, model_key):
            return models[model_key]

        def get_model_summary(self, model_key):
            return self._catalog[model_key]

    query = SemanticQuery(
        "orders", metrics=["revenue"], group_by=["customers.segment"]
    )
    result = QueryResolver(
        SemanticPlanner(Semantic()), dialect="fabric"
    ).resolve(query, models["orders"], "main")
    assert result.full_sql == (
        "SELECT [m1].[segment] AS [segment], SUM([m0].[amount]) AS [revenue] FROM "
        "[main].[gold].[orders] AS [m0] LEFT JOIN [main].[gold].[customers] AS [m1] "
        "ON [m0].[customer_id] = [m1].[id] AND [m0].[customer_tenant] = "
        "[m1].[tenant] GROUP BY [m1].[segment]"
    )


def test_fabric_composite_left_join_preserves_unmatched_left_keys():
    from sqlglot import exp, parse_one

    tree = parse_one(render("SELECT a AS x, b, amount FROM sales LEFT JOIN costs USING (a, b)", "fabric"),
                     read="fabric")
    assert [col.table for col in tree.expressions[0].find_all(exp.Column)] == ["sales"]
    assert tree.expressions[1].table == "sales"
    assert tree.expressions[2].table == ""
    join, = tree.args["joins"]
    assert join.side == "LEFT"
    assert [(eq.this.table, eq.this.name, eq.expression.table, eq.expression.name)
            for eq in join.args["on"].find_all(exp.EQ)] == [
                ("sales", "a", "costs", "a"), ("sales", "b", "costs", "b")]
    for projection, side in [("*", "LEFT"), ("a", "FULL"), ("a", "RIGHT")]:
        with pytest.raises(DialectError, match="USING"):
            render(f"SELECT {projection} FROM sales {side} JOIN costs USING (a, b)", "fabric")
