"""Shared, stateless orchestration for thin SQL connectors (Plan 47.11)."""

import pytest

from skifer.core.connector import ConnectorCapabilities, ExecutionResult
from skifer.core.ir import parse_to_ir
from skifer.core.pipeline import PublicationRefused, compile, execute, publish, report
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import SqlCompilationError


PIPELINE_YAML = """
tables:
  - name: orders
    alias: ord
select_final:
  - [id, id]
"""

R3_YAML = """
data_product:
  id: finance.orders
  version: 1.0.0
  owner: finance
contract:
  output:
    id:
      logical_type: integer
      required: true
      unique: true
tables:
  - name: orders
    alias: ord
select_final:
  - [id, id]
"""

NON_DELTA_SINK_YAML = PIPELINE_YAML + """
sink:
  type: postgres
"""

NON_TABLE_MATERIALIZATION_YAML = PIPELINE_YAML + """
materialization: materialized_view
"""

CAST_PIPELINE_YAML = """
tables:
  - name: orders
    alias: ord
select_final:
  - [amount, amount, [cast:double]]
"""

RAW_EXPR_PIPELINE_YAML = """
tables:
  - name: orders
    alias: ord
select_final:
  - [amount, amount_plus_one, ["expr:amount + 1"]]
"""

DELTA_SINK_YAML = PIPELINE_YAML + """
sink:
  type: delta
"""

DELTA_SINK_SCHEMA_OVERRIDE_YAML = PIPELINE_YAML + """
sink:
  type: delta
  schema: x
"""

DELTA_SINK_TABLE_OVERRIDE_YAML = PIPELINE_YAML + """
sink:
  type: delta
  table: y
"""

TABLE_MATERIALIZATION_YAML = PIPELINE_YAML + """
materialization: table
"""

OBSERVABILITY_YAML = PIPELINE_YAML + """
observability:
  freshness:
    max_delay: 2h
  volume:
    min_rows: 1
    variation_threshold: 0.3
  schema_drift:
    enabled: true
  custom_checks:
    - sql: SELECT COUNT(*) FROM {table}
      expect: 0
      severity: critical
    - name: negative_amount
      violations:
        - id:less_than:0
"""


class MemoryConnector:
    def __init__(self, *, writes=("overwrite", "append")):
        self.capabilities = ConnectorCapabilities("duckdb", writes)
        self.calls = []

    def resolve_fqn(self, name):
        self.calls.append(("resolve_fqn", name))
        return f"main.{name}"

    def execute_sql_with_metadata(self, sql):
        self.calls.append(("execute_sql_with_metadata", sql))
        return ExecutionResult(dataframe=[{"id": 1}], statement_id="query-1")

    def write_table(self, fqn, select_sql, mode):
        self.calls.append(("write_table", fqn, select_sql, mode))

    def guarantees_table_format(self, fqn, mode, table_format):
        return table_format == "delta"


class NativeTableConnector:
    def __init__(self):
        self._memory = MemoryConnector()
        self.capabilities = self._memory.capabilities
        self.calls = self._memory.calls

    def resolve_fqn(self, name):
        return self._memory.resolve_fqn(name)

    def write_table(self, fqn, select_sql, mode):
        return self._memory.write_table(fqn, select_sql, mode)


class NonGuaranteeingConnector(MemoryConnector):
    def guarantees_table_format(self, fqn, mode, table_format):
        return False


class FailingGuaranteeConnector(MemoryConnector):
    def guarantees_table_format(self, fqn, mode, table_format):
        raise RuntimeError("format inspection failed")


def _parsed(yaml=PIPELINE_YAML, *, allow_raw_sql=False):
    return parse_to_ir(parse_schema(yaml, allow_raw_sql=allow_raw_sql))


def test_report_uses_the_connector_dialect_without_calling_it():
    connector = MemoryConnector()

    assert report(_parsed(), connector) == {}
    assert connector.calls == []


def test_report_distinguishes_capabilities_by_connector_dialect():
    databricks = MemoryConnector()
    databricks.capabilities = ConnectorCapabilities("databricks", ())
    duckdb = MemoryConnector()
    duckdb.capabilities = ConnectorCapabilities("duckdb", ())

    databricks_report = report(_parsed(CAST_PIPELINE_YAML), databricks)
    duckdb_report = report(_parsed(CAST_PIPELINE_YAML), duckdb)

    assert databricks_report["op:cast"].kind == "supported"
    assert duckdb_report["op:cast"].kind == "conditional"
    assert databricks_report != duckdb_report
    assert databricks.calls == []
    assert duckdb.calls == []


def test_compile_resolves_sources_through_the_connector():
    connector = MemoryConnector()

    sql = compile(_parsed(), connector)

    assert 'FROM "main"."orders"' in sql
    assert connector.calls == [("resolve_fqn", "orders")]


def test_execute_compiles_then_returns_the_connector_result():
    connector = MemoryConnector()

    result = execute(_parsed(), connector)

    assert result == ExecutionResult(
        dataframe=[{"id": 1}], statement_id="query-1"
    )
    assert connector.calls[0] == ("resolve_fqn", "orders")
    assert connector.calls[1][0] == "execute_sql_with_metadata"
    assert 'FROM "main"."orders"' in connector.calls[1][1]


def test_publish_compiles_then_writes_the_requested_target():
    connector = MemoryConnector()

    publish(_parsed(), connector, "analytics.orders", "overwrite")

    assert connector.calls[0] == ("resolve_fqn", "orders")
    assert connector.calls[1][0:2] == ("write_table", "analytics.orders")
    assert 'FROM "main"."orders"' in connector.calls[1][2]
    assert connector.calls[1][3] == "overwrite"


def test_publish_names_observability_checks_before_calling_connector():
    connector = MemoryConnector()
    message = (
        "Connector publication cannot evaluate observability checks: "
        "CustomSqlCheck, FreshnessCheck, SchemaDriftCheck, VolumeCheck, "
        "VolumeVariationCheck, negative_amount; publish through SkiferEngine with a "
        "monitor, or remove them"
    )

    with pytest.raises(PublicationRefused) as caught:
        publish(
            _parsed(OBSERVABILITY_YAML, allow_raw_sql=True),
            connector,
            "analytics.orders",
            "overwrite",
        )

    assert str(caught.value) == message


def test_native_table_without_sink_still_publishes():
    connector = NativeTableConnector()

    publish(_parsed(), connector, "analytics.orders", "overwrite")

    assert connector.calls[0] == ("resolve_fqn", "orders")
    assert connector.calls[1][0:2] == ("write_table", "analytics.orders")


@pytest.mark.parametrize(
    "connector",
    [
        NativeTableConnector(),
        NonGuaranteeingConnector(),
        FailingGuaranteeConnector(),
    ],
    ids=["capability-absent", "not-guaranteed", "inspection-error"],
)
def test_explicit_delta_refused_by_native_table_connector(connector):
    with pytest.raises(PublicationRefused) as caught:
        publish(_parsed(DELTA_SINK_YAML), connector, "analytics.orders", "overwrite")

    assert str(caught.value) == "Sink format 'delta' is not guaranteed for this write"
    assert connector.calls == []


@pytest.mark.parametrize(
    ("yaml", "mode", "writes"),
    [
        (DELTA_SINK_YAML, "overwrite", ("overwrite",)),
        (TABLE_MATERIALIZATION_YAML, "overwrite", ("overwrite",)),
        (PIPELINE_YAML, "append", ("append",)),
    ],
)
def test_publish_accepts_declared_table_paths(yaml, mode, writes):
    connector = MemoryConnector(writes=writes)

    publish(_parsed(yaml), connector, "analytics.orders", mode)

    assert connector.calls[0] == ("resolve_fqn", "orders")
    assert connector.calls[1][0:2] == ("write_table", "analytics.orders")
    assert 'FROM "main"."orders"' in connector.calls[1][2]
    assert connector.calls[1][3] == mode


@pytest.mark.parametrize(
    ("yaml", "mode", "message"),
    [
        (R3_YAML, "overwrite", "SkiferEngine"),
        (NON_DELTA_SINK_YAML, "overwrite", "sink type 'postgres'"),
        (DELTA_SINK_SCHEMA_OVERRIDE_YAML, "overwrite", "FQN passed"),
        (DELTA_SINK_TABLE_OVERRIDE_YAML, "overwrite", "FQN passed"),
        (NON_TABLE_MATERIALIZATION_YAML, "overwrite", "materialization type 'table'"),
        (PIPELINE_YAML, "merge", "write mode 'merge'"),
    ],
)
def test_publish_refuses_before_calling_any_connector_method(yaml, mode, message):
    connector = MemoryConnector()

    with pytest.raises(PublicationRefused, match=message):
        publish(_parsed(yaml), connector, "analytics.orders", mode)

    assert connector.calls == []


def test_publish_refuses_a_non_mapping_sink_before_calling_connector():
    connector = MemoryConnector()
    parsed = _parsed()
    parsed.raw["sink"] = "delta"

    with pytest.raises(PublicationRefused, match="'sink' to be a mapping or null"):
        publish(parsed, connector, "analytics.orders", "overwrite")

    assert connector.calls == []


def test_raw_sql_waiver_does_not_grant_duckdb_expr_capability():
    connector = MemoryConnector()

    with pytest.warns(FutureWarning, match="legacy allow_raw_sql waiver"):
        with pytest.raises(SqlCompilationError, match="'op:expr'"):
            publish(
                _parsed(RAW_EXPR_PIPELINE_YAML, allow_raw_sql=True),
                connector,
                "analytics.orders",
                "overwrite",
                allow_raw_sql=True,
            )

    assert connector.calls == []


FABRIC_JOIN_YAML = """
tables:
  - {name: orders, alias: ord}
  - {name: customers, alias: cust}
join:
  - {table_from: [ord, id], table_to: [cust, id], type: inner}
select_final:
  - [id, id]
"""


@pytest.fixture
def preflight_connector():
    from unittest.mock import Mock

    connector = MemoryConnector()
    effects = Mock()
    for name in ("execute_sql_with_metadata", "write_table", "create_or_replace_view",
                 "guarantees_table_format"):
        setattr(connector, name, getattr(effects, name))
    yield connector
    assert effects.mock_calls == []


@pytest.mark.parametrize(("yaml", "dialect", "kwargs", "reason"), [
    (PIPELINE_YAML + "business_rules: [flag_high_value]", "duckdb", {"action": "execute"},
     "Python business_rules ['flag_high_value'] cannot be compiled to SQL. "
     "Materialize them upstream in a silver table, then join/aggregate that table here."),
    (FABRIC_JOIN_YAML, "fabric", {"action": "execute", "accepted_conditions": ("join:inner",)},
     "Construction 'USING' is not allowed for target 'fabric'."),
    (PIPELINE_YAML, "duckdb", {"action": "publish"}, "publication requires a write mode"),
    (PIPELINE_YAML, "duckdb", {"action": "publish", "mode": "merge"},
     "Connector does not support write mode 'merge'; supported modes: ['append', 'overwrite']."),
    (RAW_EXPR_PIPELINE_YAML, "duckdb", {"action": "publish", "mode": "append"},
     "authoring.raw_sql — <inline>, select_final[0].ops[0] — expr is not allowed in strict mode. "
     "Use a catalogue operation, or a Column rule on a Spark runtime."),
    (RAW_EXPR_PIPELINE_YAML, "duckdb", {"action": "execute", "allow_raw_sql": True},
     "Capabilities refused for 'duckdb': 'op:expr': raw SQL fragments are authored in Spark SQL "
     "and are not rendered for another target"),
    (PIPELINE_YAML, "duckdb", {"action": "compile", "accepted_conditions": ("bogus",)},
     "Accepted capability 'bogus' is not conditional for this pipeline on 'duckdb'."),
    (PIPELINE_YAML.replace("[id, id]", "[id, id, [abs]]"), "duckdb",
     {"action": "compile", "accepted_conditions": ("op:abs",)},
     "Accepted capability 'op:abs' is not conditional for this pipeline on 'duckdb'."),
])
def test_preflight_refusal(preflight_connector, yaml, dialect, kwargs, reason):
    from skifer.core.pipeline import preflight

    preflight_connector.capabilities = ConnectorCapabilities(dialect, ("append", "overwrite"))
    parsed = parse_to_ir(parse_schema(yaml, allow_raw_sql=True, _warn_legacy=False))
    result = preflight(parsed, preflight_connector, **kwargs)
    assert result.blocking == (reason,)
    assert not result.ok
    assert result.sql is None


@pytest.mark.parametrize("action", ["compile", "execute", "publish"])
@pytest.mark.parametrize("yaml", [PIPELINE_YAML, DELTA_SINK_YAML], ids=["native", "delta"])
def test_preflight_connector_surface(action, yaml):
    from unittest.mock import Mock

    from skifer.core.pipeline import preflight

    memory = MemoryConnector()
    delegate = Mock(capabilities=memory.capabilities, resolve_fqn=memory.resolve_fqn)
    accessed = []

    class RecordingConnector:
        def __getattr__(self, name):
            accessed.append(name)
            return getattr(delegate, name)

    result = preflight(_parsed(yaml), RecordingConnector(), action=action,
                       mode="overwrite" if action == "publish" else None)

    assert set(accessed) == {"capabilities", "resolve_fqn"}
    assert result.ok


def test_preflight_delta_defers_inspection(preflight_connector):
    from skifer.core.pipeline import preflight

    parsed = _parsed(DELTA_SINK_YAML)
    result = preflight(parsed, preflight_connector, action="publish", mode="overwrite")
    assert result.ok
    assert result.requires_destination == (
        "write permissions", "target existence and format", "guarantees_table_format for delta",
    )
    assert result.sql == compile(parsed, preflight_connector)


def test_preflight_unknown_action(preflight_connector):
    from skifer.core.pipeline import preflight

    with pytest.raises(ValueError) as caught:
        preflight(_parsed(), preflight_connector, action="drop")
    assert str(caught.value) == "Unknown preflight action 'drop'."


def test_publish_static_refusal_precedence(preflight_connector):
    parsed = _parsed()
    raw = parsed.raw
    raw.update(observability={"volume": {"min_rows": 1}}, data_product={},
               sink="invalid", materialization={"type": "materialized_view"})

    def refused(message):
        with pytest.raises(PublicationRefused) as caught:
            publish(parsed, preflight_connector, "main.out", "merge")
        assert str(caught.value) == message
        assert preflight_connector.calls == []

    refused("Connector publication cannot evaluate observability checks: VolumeCheck; "
            "publish through SkiferEngine with a monitor, or remove them")
    del raw["observability"]
    refused("A pipeline declaring 'data_product' must be published through SkiferEngine.")
    del raw["data_product"]
    refused("Connector publication requires 'sink' to be a mapping or null.")
    raw["sink"] = {"schema": "override", "type": "postgres"}
    refused("The FQN passed to connector publication is authoritative; remove the "
            "sink schema/table override or publish through SkiferEngine.")
    del raw["sink"]["schema"]
    refused("Connector publication does not support sink type 'postgres'; only 'delta' is supported.")
    raw["sink"] = {"type": "delta"}
    refused("Connector publication supports only materialization type 'table', got 'materialized_view'.")
    del raw["materialization"]
    refused("Connector does not support write mode 'merge'; supported modes: ['append', 'overwrite'].")
