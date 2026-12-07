"""Plan 50.2A — shared strict authoring policy."""

from __future__ import annotations

import textwrap

import pytest

from skifer.core.authoring_policy import (
    AuthoringPolicyError,
    check_authoring,
    enforce_authoring,
)
from skifer.core.ir import ParsedColumnSpec, ParsedOp, ParsedSchema, parse_to_ir
from skifer.core.schema_loader import load_schema, parse_schema


def _issues(yaml_text: str):
    return check_authoring(parse_schema(textwrap.dedent(yaml_text)))


def test_nested_then_expr_reports_partial_path(tmp_path):
    child = tmp_path / "child.yaml"
    child.write_text(
        textwrap.dedent(
            """
            tables:
              - name: source.orders
            select_final:
              - source: status
                target: status_label
                ops:
                  - when: "equals:DONE"
                    then: "expr:upper(status)"
                  - else: "lit:Unknown"
            """
        ),
        encoding="utf-8",
    )
    parent = tmp_path / "parent.yaml"
    parent.write_text(
        textwrap.dedent(
            """
            partials:
              - alias: prepared
                path: child.yaml
            tables:
              - name: source.base
            keep_all_columns: true
            """
        ),
        encoding="utf-8",
    )

    issues = check_authoring(load_schema(parent), source=parent)

    assert len(issues) == 1
    assert issues[0].code == "authoring.raw_sql"
    assert issues[0].path == "partials[0]:select_final[0].ops[0].then"
    assert str(child) in issues[0].message
    assert "upper(status)" not in issues[0].message


def test_having_sql_refused_but_typed_filter_allowed():
    raw = _issues(
        """
        tables:
          - name: source.orders
        aggregate:
          group_by: [status]
          measures:
            - [amount, total, sum]
          having: ["total:sql:total > 10"]
        """
    )
    typed = _issues(
        """
        tables:
          - name: source.orders
        aggregate:
          group_by: [status]
          measures:
            - [amount, total, sum]
          having: ["total:greater_than:10"]
        """
    )

    assert [issue.path for issue in raw] == ["aggregate.having[0]"]
    assert typed == ()


def test_sql_words_in_literals_are_data():
    issues = _issues(
        """
        tables:
          - name: source.orders
            filter:
              - "status:equals:DROP TABLE"
            fields:
              - [sql_text, sql_text, ["cast:decimal(12,2)"]]
        select_final:
          - [literal:SELECT 1 FROM x, note]
          - [sql_text, sql_text]
        """
    )

    assert issues == ()


def test_file_dict_and_ir_get_same_verdict(tmp_path):
    yaml_text = textwrap.dedent(
        """
        tables:
          - name: source.orders
        select_final:
          - [amount, doubled, ["expr:amount * 2"]]
        """
    )
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml_text, encoding="utf-8")
    from_file = load_schema(path)
    from_text = parse_schema(yaml_text)
    hand_built = ParsedSchema(
        select_final=[
            ParsedColumnSpec(
                source="amount",
                target="doubled",
                ops=[ParsedOp("expr", ("amount * 2",))],
            )
        ]
    )

    verdicts = [
        [(issue.code, issue.path) for issue in check_authoring(schema)]
        for schema in (from_file, from_text, hand_built)
    ]
    assert verdicts == [
        [("authoring.raw_sql", "select_final[0].ops[0]")],
        [("authoring.raw_sql", "select_final[0].ops[0]")],
        [("authoring.raw_sql", "select_final[0].ops[0]")],
    ]
    assert [(issue.code, issue.path) for issue in check_authoring(parse_to_ir(from_text))] == verdicts[0]


@pytest.mark.parametrize(
    ("yaml_text", "expected_path"),
    [
        (
            """
            tables:
              - name: source.orders
                fields: [[amount, amount, ["expr:amount + 1"]]]
            keep_all_columns: true
            """,
            "tables[0].fields[0].ops[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            add_columns: [[amount, doubled, ["expr:amount * 2"]]]
            keep_all_columns: true
            """,
            "add_columns[0].ops[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            select_final: [[amount, doubled, ["expr:amount * 2"]]]
            """,
            "select_final[0].ops[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            select_final:
              - from: amount
                as: doubled
                ops: [{expr: "amount * 2"}]
            """,
            "select_final[0].ops[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            select_final:
              - source: status
                target: label
                ops:
                  - when: "equals:DONE"
                    then: "expr:upper(status)"
                  - else: "lit:Unknown"
            """,
            "select_final[0].ops[0].then",
        ),
        (
            """
            tables: [{name: source.orders}]
            select_final:
              - source: status
                target: label
                ops:
                  - when: "sql:status = 'DONE'"
                    then: "lit:Done"
                  - else: "lit:Other"
            """,
            "select_final[0].ops[0].when",
        ),
        (
            """
            tables:
              - name: source.orders
                filter: ["status:sql:status = 'DONE'"]
            keep_all_columns: true
            """,
            "tables[0].filter[0]",
        ),
        (
            """
            tables:
              - name: source.orders
                filter:
                  - {column: status, operator: sql, value: "status = 'DONE'"}
            keep_all_columns: true
            """,
            "tables[0].filter[0]",
        ),
        (
            """
            tables:
              - name: source.orders
                filter:
                  status: {sql: "status = 'DONE'"}
            keep_all_columns: true
            """,
            "tables[0].filter[0]",
        ),
        (
            """
            tables:
              - name: source.orders
                filter_groups: [["status:sql:status = 'DONE'"]]
            keep_all_columns: true
            """,
            "tables[0].filter_groups[0][0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            where: ["status:sql:status = 'DONE'"]
            keep_all_columns: true
            """,
            "where[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            where_groups: [["status:sql:status = 'DONE'"]]
            keep_all_columns: true
            """,
            "where_groups[0][0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            aggregate:
              group_by: [status]
              measures: [[amount, total, sum]]
              having: ["total:sql:total > 10"]
            """,
            "aggregate.having[0]",
        ),
        (
            """
            tables: [{name: source.orders}]
            keep_all_columns: true
            observability:
              custom_checks:
                - {name: valid, sql: "SELECT COUNT(*) FROM x"}
            """,
            "observability.custom_checks[0].sql",
        ),
        (
            """
            tables:
              - name: loaded
                source_type: loader
                function_name: load_rows
                arguments: {filter_expr: "amount > 0"}
            keep_all_columns: true
            """,
            "tables[0].arguments.filter_expr",
        ),
        (
            """
            materialization:
              type: materialized_view
              schedule: "EVERY 6 HOURS"
            tables: [{name: source.orders}]
            keep_all_columns: true
            """,
            "materialization.schedule",
        ),
    ],
)
def test_each_raw_sql_surface_reports_one_localized_issue(yaml_text, expected_path):
    issues = _issues(yaml_text)

    assert len(issues) == 1
    assert issues[0].code == "authoring.raw_sql"
    assert issues[0].path == expected_path


@pytest.mark.parametrize("value", ["false", 0, "no"])
def test_enforce_allow_raw_sql_must_be_boolean(value):
    with pytest.raises(TypeError, match="boolean"):
        enforce_authoring({}, allow_raw_sql=value)


def test_enforce_true_bypasses_check_and_false_raises():
    schema = parse_schema(
        """
        tables: [{name: source.orders}]
        select_final: [[amount, doubled, ["expr:amount * 2"]]]
        """
    )

    enforce_authoring(schema, allow_raw_sql=True)
    with pytest.raises(AuthoringPolicyError) as raised:
        enforce_authoring(schema, allow_raw_sql=False)
    assert raised.value.issues[0].path == "select_final[0].ops[0]"


def test_dict_else_expr_reports_document_path():
    issues = _issues(
        """
        tables: [{name: source.orders}]
        select_final:
          - source: status
            target: label
            ops:
              - when: "equals:DONE"
                then: "lit:Done"
              - else: "expr:upper(status)"
        """
    )

    assert [(issue.code, issue.path) for issue in issues] == [
        ("authoring.raw_sql", "select_final[0].ops[1].else")
    ]


def test_two_level_partial_reports_grandchild_path_and_source(tmp_path):
    grandchild = tmp_path / "grandchild.yaml"
    grandchild.write_text(
        textwrap.dedent(
            """
            tables: [{name: source.orders}]
            select_final: [[amount, doubled, ["expr:amount * 2"]]]
            """
        ),
        encoding="utf-8",
    )
    child = tmp_path / "child.yaml"
    child.write_text(
        textwrap.dedent(
            """
            partials:
              - alias: nested
                path: grandchild.yaml
            tables: [{name: source.child}]
            keep_all_columns: true
            """
        ),
        encoding="utf-8",
    )
    parent = tmp_path / "parent.yaml"
    parent.write_text(
        textwrap.dedent(
            """
            partials:
              - alias: prepared
                path: child.yaml
            tables: [{name: source.parent}]
            keep_all_columns: true
            """
        ),
        encoding="utf-8",
    )

    issues = check_authoring(load_schema(parent), source=parent)

    assert [(issue.code, issue.path) for issue in issues] == [
        (
            "authoring.raw_sql",
            "partials[0]:partials[0]:select_final[0].ops[0]",
        )
    ]
    assert str(grandchild) in issues[0].message


def test_filter_operator_matching_is_case_insensitive():
    issues = _issues(
        """
        tables:
          - name: source.orders
            filter: ["amount:SQL:amount > 0"]
        keep_all_columns: true
        """
    )

    assert [(issue.code, issue.path) for issue in issues] == [
        ("authoring.raw_sql", "tables[0].filter[0]")
    ]


@pytest.mark.parametrize(
    "schedule",
    [
        "{every: 6, unit: hours}",
        '{cron: "0 0 6 * * ?", timezone: Europe/Paris}',
    ],
)
def test_structured_schedule_is_not_an_authoring_issue(schedule):
    document = parse_schema(
        f"""
        materialization:
          type: materialized_view
          schedule: {schedule}
        tables: [{{name: source.orders}}]
        keep_all_columns: true
        """
    )

    assert check_authoring(document) == ()
    assert check_authoring(parse_to_ir(document)) == ()


_ALL_RAW_SQL_SURFACES = [
    pytest.param(
        """
        tables:
          - name: source.orders
            fields: [[amount, amount, ["expr:amount + 1"]]]
        keep_all_columns: true
        """,
        "tables[0].fields[0].ops[0]",
        "Use a catalogue operation, or a Column rule on a Spark runtime.",
        id="fields-expr",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        add_columns: [[amount, doubled, ["expr:amount * 2"]]]
        keep_all_columns: true
        """,
        "add_columns[0].ops[0]",
        "Use a catalogue operation, or a Column rule on a Spark runtime.",
        id="add-columns-expr",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        select_final: [[amount, doubled, ["expr:amount * 2"]]]
        """,
        "select_final[0].ops[0]",
        "Use a catalogue operation, or a Column rule on a Spark runtime.",
        id="select-final-list-expr",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        select_final:
          - from: amount
            as: doubled
            ops: [{expr: "amount * 2"}]
        """,
        "select_final[0].ops[0]",
        "Use a catalogue operation, or a Column rule on a Spark runtime.",
        id="select-final-dict-expr",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        select_final:
          - source: status
            target: label
            ops:
              - when: "equals:DONE"
                then: "expr:upper(status)"
              - else: "lit:Unknown"
        """,
        "select_final[0].ops[0].then",
        "Use a catalogue operation, or a Column rule on a Spark runtime.",
        id="when-then-expr",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        select_final:
          - source: status
            target: label
            ops:
              - when: "sql:status = 'DONE'"
                then: "lit:Done"
              - else: "lit:Other"
        """,
        "select_final[0].ops[0].when",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="when-sql-filter",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        select_final:
          - [status, s, ["when:sql:amount > 0", "then:lit:1", "else:lit:0"]]
        """,
        "select_final[0].ops[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="when-sql-filter-list",
    ),
    pytest.param(
        """
        tables:
          - name: source.orders
            filter: ["status:sql:status = 'DONE'"]
        keep_all_columns: true
        """,
        "tables[0].filter[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="filter-string",
    ),
    pytest.param(
        """
        tables:
          - name: source.orders
            filter:
              - {column: status, operator: sql, value: "status = 'DONE'"}
        keep_all_columns: true
        """,
        "tables[0].filter[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="filter-record",
    ),
    pytest.param(
        """
        tables:
          - name: source.orders
            filter:
              status: {sql: "status = 'DONE'"}
        keep_all_columns: true
        """,
        "tables[0].filter[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="filter-mapping",
    ),
    pytest.param(
        """
        tables:
          - name: source.orders
            filter_groups: [["status:sql:status = 'DONE'"]]
        keep_all_columns: true
        """,
        "tables[0].filter_groups[0][0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="filter-groups",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        where: ["status:sql:status = 'DONE'"]
        keep_all_columns: true
        """,
        "where[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="where",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        where_groups: [["status:sql:status = 'DONE'"]]
        keep_all_columns: true
        """,
        "where_groups[0][0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="where-groups",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        aggregate:
          group_by: [status]
          measures: [[amount, total, sum]]
          having: ["total:sql:total > 10"]
        """,
        "aggregate.having[0]",
        "Use a typed filter operator, e.g. amount:less_than:0.",
        id="having",
    ),
    pytest.param(
        """
        tables: [{name: source.orders}]
        keep_all_columns: true
        observability:
          custom_checks:
            - {name: valid, sql: "SELECT COUNT(*) FROM x"}
        """,
        "observability.custom_checks[0].sql",
        "Use custom_checks[].violations.",
        id="custom-check",
    ),
    pytest.param(
        """
        tables:
          - name: loaded
            source_type: loader
            function_name: load_rows
            arguments: {filter_expr: "amount > 0"}
        keep_all_columns: true
        """,
        "tables[0].arguments.filter_expr",
        "Use the loader's `filter` argument (filter grammar).",
        id="loader-filter-expr",
    ),
    pytest.param(
        """
        tables:
          - name: loaded
            source_type: loader
            function_name: load_rows
            arguments:
              filter: ["ignored:sql:amount > 0"]
        keep_all_columns: true
        """,
        "tables[0].arguments.filter[0]",
        "Use a typed filter operator",
        id="loader-filter-sql-string",
    ),
    pytest.param(
        """
        tables:
          - name: loaded
            source_type: loader
            function_name: load_rows
            arguments:
              filter: [{column: ignored, operator: SQL, value: "amount > 0"}]
        keep_all_columns: true
        """,
        "tables[0].arguments.filter[0]",
        "Use a typed filter operator",
        id="loader-filter-sql-dict",
    ),
    pytest.param(
        """
        tables:
          - name: loaded
            source_type: loader
            function_name: load_rows
            arguments:
              filter: {ignored: {sql: "amount > 0"}}
        keep_all_columns: true
        """,
        "tables[0].arguments.filter[0]",
        "Use a typed filter operator",
        id="loader-filter-sql-mapping",
    ),
    pytest.param(
        """
        materialization:
          type: materialized_view
          schedule: "EVERY 6 HOURS"
        tables: [{name: source.orders}]
        keep_all_columns: true
        """,
        "materialization.schedule",
        "Use a structured schedule ({every: 6, unit: hours} or",
        id="free-text-schedule",
    ),
]


def test_free_text_schedule_remedy_names_both_complete_structured_forms():
    issues = _issues(
        """
        materialization:
          type: materialized_view
          schedule: "EVERY 6 HOURS"
        tables: [{name: source.orders}]
        keep_all_columns: true
        """
    )

    assert (
        "Use a structured schedule ({every: 6, unit: hours} or "
        '{cron: "0 0 6 * * ?", timezone: Europe/Paris}).'
    ) in issues[0].message


@pytest.mark.parametrize(
    ("yaml_text", "expected_path", "expected_remedy"),
    _ALL_RAW_SQL_SURFACES,
)
def test_dict_and_ir_get_same_verdict_for_every_raw_sql_surface(
    yaml_text,
    expected_path,
    expected_remedy,
):
    document = parse_schema(textwrap.dedent(yaml_text))
    document_issues = check_authoring(document)
    ir_issues = check_authoring(parse_to_ir(document))

    expected_verdict = [("authoring.raw_sql", expected_path)]
    assert [(issue.code, issue.path) for issue in document_issues] == expected_verdict
    assert [(issue.code, issue.path) for issue in ir_issues] == expected_verdict
    assert expected_remedy in document_issues[0].message
    assert expected_remedy in ir_issues[0].message


def test_ir_raw_only_authoring_gates_are_explicit():
    # ParsedSchema has no typed observability/custom-check node; parse_to_ir retains that
    # gate in ``raw``. Nested partial schemas likewise remain normalized documents rather
    # than recursively parsed IR nodes. Both still receive the same author-visible paths.
    document = parse_schema(
        """
        tables: [{name: source.orders}]
        keep_all_columns: true
        observability:
          custom_checks: [{name: valid, sql: "SELECT 1"}]
        """
    )
    parsed = parse_to_ir(document)

    assert not hasattr(parsed, "observability")
    assert parsed.raw["observability"] == document["observability"]
