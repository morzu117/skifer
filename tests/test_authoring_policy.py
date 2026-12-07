"""Plan 50.2A — shared strict authoring policy."""

from __future__ import annotations

import textwrap
from types import SimpleNamespace
import warnings

import pytest

from skifer.core.authoring_policy import (
    AuthoringPolicyError,
    check_authoring,
    enforce_authoring,
    resolve_allow_raw_sql,
)
from skifer.core.ir import (
    ParsedColumnSpec,
    ParsedFilter,
    ParsedOp,
    ParsedSchema,
    parse_to_ir,
)
from skifer.core.schema_loader import load_schema, parse_schema


def _issues(yaml_text: str):
    return check_authoring(
        parse_schema(textwrap.dedent(yaml_text), allow_raw_sql=True)
    )


def test_default_strict_across_public_entries(tmp_path, monkeypatch):
    from skifer.core.interpreter import SchemaInterpreter
    from skifer.core.loaders import load_generic_explode_union
    from skifer.core.pipeline import compile as compile_pipeline
    from skifer.core.pipeline import execute, publish
    from skifer.core.spark_backend import SparkBackend
    from skifer.core.sql_compiler import (
        SqlCompilationError,
        compile_column_spec,
        compile_filter,
        compile_op,
        compile_select,
    )
    from skifer.observability.contracts import ContractExtractor

    yaml_text = textwrap.dedent(
        """
        tables: [{name: source.orders}]
        select_final: [[amount, doubled, ["expr:amount * 2"]]]
        """
    )
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml_text, encoding="utf-8")
    normalized = parse_schema(yaml_text, allow_raw_sql=True)
    parsed = parse_to_ir(normalized)

    class Connector:
        capabilities = SimpleNamespace(dialect="databricks", writes={"overwrite"})

        def __init__(self):
            self.effects = []

        def resolve_fqn(self, name):
            return name

        def execute_sql_with_metadata(self, sql):
            self.effects.append(sql)

        def write_table(self, fqn, sql, mode):
            self.effects.append((fqn, sql, mode))

    connector = Connector()
    interpreter = SchemaInterpreter(backend=object(), context=object())

    class Context:
        config = {}
        is_job_execution = False
        config_path = None

        @staticmethod
        def env_config():
            return {}

    runtime_interpreter = SchemaInterpreter(backend=object(), context=Context())
    backend = object.__new__(SparkBackend)
    monkeypatch.setattr("skifer.core.spark_backend.F.col", lambda name: name)

    entries = (
        lambda: parse_schema(yaml_text),
        lambda: load_schema(path),
        lambda: compile_filter(ParsedFilter("amount", "sql", "amount > 0")),
        lambda: compile_op("amount", ParsedOp("expr", ("amount * 2",))),
        lambda: compile_column_spec(parsed.select_final[0]),
        lambda: compile_select(parsed),
        lambda: compile_pipeline(parsed, connector),
        lambda: execute(parsed, connector),
        lambda: publish(parsed, connector, "gold.orders", "overwrite"),
        lambda: interpreter.get_select_expressions(normalized["select_final"]),
        lambda: runtime_interpreter.process_schema(
            normalized,
            dataframes_in={"source.orders": object()},
        ),
        lambda: backend.apply_op(None, ParsedOp("expr", ("1 + 1",))),
        lambda: backend.build_filter(ParsedFilter("x", "sql", "x > 0")),
        lambda: load_generic_explode_union(
            None,
            "source.orders",
            filter_expr="amount > 0",
            union_config={"branches": []},
        ),
        lambda: ContractExtractor().extract(
            {
                "tables": [{"name": "source.orders"}],
                "observability": {"custom_checks": [{"sql": "SELECT 1"}]},
            }
        ),
    )

    for entry in entries:
        with pytest.raises((AuthoringPolicyError, SqlCompilationError, ValueError)):
            entry()
    assert connector.effects == []


def test_direct_parse_warns_once_with_distinct_gate_count():
    from skifer.core.sql_compiler import compile_column_spec

    one_gate = """
tables: [{name: source.orders}]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
"""
    with pytest.warns(FutureWarning) as warnings_seen:
        parse_schema(one_gate, allow_raw_sql=True)
    assert len(warnings_seen) == 1
    assert "1 author-SQL gate(s)" in str(warnings_seen[0].message)

    two_gates = """
tables:
  - name: source.orders
    filter: ["amount:sql:amount > 0"]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
"""
    with pytest.warns(FutureWarning) as warnings_seen:
        parse_schema(two_gates, allow_raw_sql=True)
    assert len(warnings_seen) == 1
    assert "2 author-SQL gate(s)" in str(warnings_seen[0].message)

    spec = ParsedColumnSpec(
        source="amount",
        target="doubled",
        ops=(
            ParsedOp("expr", ("amount + 1",)),
            ParsedOp("expr", ("amount * 2",)),
        ),
    )
    with pytest.warns(FutureWarning) as warnings_seen:
        compile_column_spec(spec, allow_raw_sql=True)
    assert len(warnings_seen) == 1
    assert "2 author-SQL gate(s)" in str(warnings_seen[0].message)


def test_successive_direct_runs_each_warn_once():
    raw = """
tables: [{name: source.orders}]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
"""
    with pytest.warns(FutureWarning) as warnings_seen:
        parse_schema(raw, allow_raw_sql=True)
        parse_schema(raw, allow_raw_sql=True)
    assert len(warnings_seen) == 2
    assert all("1 author-SQL gate(s)" in str(item.message) for item in warnings_seen)


def test_pipeline_execute_warns_once_for_nested_compile():
    from skifer.core.pipeline import execute

    raw = """
tables: [{name: source.orders}]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
"""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        parsed = parse_to_ir(parse_schema(raw, allow_raw_sql=True))

    class Connector:
        capabilities = SimpleNamespace(dialect="databricks")

        @staticmethod
        def resolve_fqn(name):
            return name

        @staticmethod
        def execute_sql_with_metadata(sql):
            return sql

    with pytest.warns(FutureWarning) as warnings_seen:
        result = execute(parsed, Connector(), allow_raw_sql=True)
    assert result.startswith("WITH ")
    assert len(warnings_seen) == 1
    assert "1 author-SQL gate(s)" in str(warnings_seen[0].message)


def test_engine_run_from_yaml_warns_once_across_load_and_compile(tmp_path):
    from skifer.core.core import SkiferEngine
    from skifer.core.sql_compiler import compile_select

    path = tmp_path / "pipeline.yaml"
    path.write_text(
        "tables: [{name: source.orders}]\n"
        'select_final: [[amount, doubled, ["expr:amount * 2"]]]\n',
        encoding="utf-8",
    )

    def run_from_yaml(yaml_path, target_layer, target_table_name, params, *, run_id):
        del target_layer, target_table_name, params, run_id
        schema = load_schema(yaml_path, allow_raw_sql=True)
        return compile_select(parse_to_ir(schema), allow_raw_sql=True)

    engine = object.__new__(SkiferEngine)
    engine._patterns = SimpleNamespace(run_from_yaml=run_from_yaml)
    engine._traced_pipeline_run = lambda run_id, call: call()

    with pytest.warns(FutureWarning) as warnings_seen:
        engine.run_from_yaml(path, "gold", "orders")
    assert len(warnings_seen) == 1
    assert "1 author-SQL gate(s)" in str(warnings_seen[0].message)


def test_params_cannot_enable_raw_sql(tmp_path):
    from skifer.core.config import ConfigurationManager

    raw = """
tables: [{name: source.orders}]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
"""
    pipeline = tmp_path / "pipeline.yaml"
    pipeline.write_text(raw, encoding="utf-8")

    with pytest.raises(AuthoringPolicyError):
        load_schema(pipeline, params={"allow_raw_sql": True})
    with pytest.raises(AuthoringPolicyError, match="pipeline YAML cannot enable"):
        parse_schema(
            "allow_raw_sql: true\ntables: [{name: source.orders}]\n",
            allow_raw_sql=True,
        )
    assert resolve_allow_raw_sql({"allow_raw_sql": True}) is True
    for value in ("true", "false", 0, 1, None):
        with pytest.raises(ValueError, match="allow_raw_sql must be a boolean"):
            resolve_allow_raw_sql({"allow_raw_sql": value})

    config = tmp_path / "config.yaml"
    config.write_text(
        "priority_check: [LOCAL]\nenvironments:\n  LOCAL:\n"
        "    catalog: null\n    allow_raw_sql: 'true'\n",
        encoding="utf-8",
    )
    with pytest.raises(
        ValueError,
        match=r"environments\.LOCAL\.allow_raw_sql must be a boolean",
    ):
        ConfigurationManager(config_path=str(config))


def test_legacy_child_rechecked(tmp_path):
    child = tmp_path / "child.yaml"
    child.write_text(
        "tables: [{name: source.orders}]\n"
        'select_final: [[amount, doubled, ["expr:amount * 2"]]]\n',
        encoding="utf-8",
    )
    parent = tmp_path / "parent.yaml"
    parent.write_text(
        "partials: [{alias: child, path: child.yaml}]\n"
        "tables: [{name: source.parent}]\nkeep_all_columns: true\n",
        encoding="utf-8",
    )

    with pytest.raises(AuthoringPolicyError):
        load_schema(parent)
    with pytest.warns(FutureWarning) as warnings_seen:
        loaded = load_schema(parent, allow_raw_sql=True)
    assert loaded["partials"][0]["schema"]["select_final"]
    assert len(warnings_seen) == 1

    child.write_text(
        "allow_raw_sql: true\ntables: [{name: source.orders}]\n"
        'select_final: [[amount, doubled, ["expr:amount * 2"]]]\n',
        encoding="utf-8",
    )
    with pytest.raises(AuthoringPolicyError, match="pipeline YAML cannot enable"):
        load_schema(parent, allow_raw_sql=True)


def test_legacy_mode_remains_tested():
    legacy = """
tables:
  - name: source.orders
    source_type: loader
    function_name: load_generic_explode_union
    arguments:
      filter_expr: amount > 0
      union_config: {branches: []}
    filter: ["amount:sql:amount > 0"]
select_final: [[amount, doubled, ["expr:amount * 2"]]]
observability:
  custom_checks: [{sql: "SELECT COUNT(*) FROM {table}", expect: 0}]
"""
    with pytest.warns(FutureWarning) as warnings_seen:
        normalized = parse_schema(legacy, allow_raw_sql=True)
    assert len(warnings_seen) == 1
    assert "4 author-SQL gate(s)" in str(warnings_seen[0].message)
    assert normalized["tables"][0]["arguments"]["filter_expr"] == "amount > 0"

    schedule = """
materialization: {type: materialized_view, schedule: "EVERY 6 HOURS"}
tables: [{name: source.orders}]
keep_all_columns: true
"""
    with pytest.warns(FutureWarning, match="1 author-SQL gate"):
        parsed_schedule = parse_schema(schedule, allow_raw_sql=True)
    assert parsed_schedule["materialization"]["schedule"] == "EVERY 6 HOURS"

    with warnings.catch_warnings(record=True) as clean_warnings:
        warnings.simplefilter("always")
        parse_schema(
            "tables: [{name: source.orders}]\nkeep_all_columns: true\n",
            allow_raw_sql=True,
        )
    assert clean_warnings == []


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

    issues = check_authoring(load_schema(parent, allow_raw_sql=True), source=parent)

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
    from_file = load_schema(path, allow_raw_sql=True)
    from_text = parse_schema(yaml_text, allow_raw_sql=True)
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
    with pytest.raises(ValueError, match="boolean"):
        enforce_authoring({}, allow_raw_sql=value)


def test_enforce_true_bypasses_check_and_false_raises():
    schema = parse_schema(
        """
        tables: [{name: source.orders}]
        select_final: [[amount, doubled, ["expr:amount * 2"]]]
        """,
        allow_raw_sql=True,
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

    issues = check_authoring(
        load_schema(parent, allow_raw_sql=True), source=parent
    )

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
    document = parse_schema(textwrap.dedent(yaml_text), allow_raw_sql=True)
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
        """,
        allow_raw_sql=True,
    )
    parsed = parse_to_ir(document)

    assert not hasattr(parsed, "observability")
    assert parsed.raw["observability"] == document["observability"]
