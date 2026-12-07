"""Tests for observability contract extraction."""
import pytest

from skifer.core.schema_loader import (
    _known_observability_output_columns,
    parse_schema,
)
from skifer.observability.checks import LoadFreshnessCheck
from skifer.observability.checks import CustomSqlCheck, ViolationCountCheck
from skifer.observability.contracts import ContractExtractor, _output_columns


def test_sla_derives_load_freshness_check():
    schema = parse_schema(
        """
data_product: {id: sales.orders, version: 1.0.0}
contract:
  sla:
    max_latency: 12h
  output:
    order_id: {}
tables:
  - name: silver.orders
select_final:
  - [order_id, order_id]
"""
    )

    contracts = ContractExtractor().extract(schema)

    load_checks = [check for check in contracts if isinstance(check, LoadFreshnessCheck)]
    assert load_checks == [
        LoadFreshnessCheck(
            table="silver.orders",
            max_delay="12h",
            severity="critical",
        )
    ]


def test_custom_checks_extract_declarative_and_historical_contracts():
    schema = parse_schema(
        """
tables:
  - name: silver.orders
observability:
  custom_checks:
    - name: negative_amount
      violations:
        - amount:less_than:0
      max_violations: 2
      severity: critical
    - name: legacy_negative_amount
      sql: SELECT COUNT(*) FROM {table} WHERE amount < 0
      expect: 0
""",
        allow_raw_sql=True,
    )

    contracts = ContractExtractor().extract(schema, allow_raw_sql=True)

    assert isinstance(contracts[0], ViolationCountCheck)
    assert contracts[0].name == "negative_amount"
    assert contracts[0].max_violations == 2
    assert contracts[0].severity == "critical"
    assert isinstance(contracts[1], CustomSqlCheck)
    assert contracts[1].expect == 0


def test_legacy_custom_sql_entry_without_name_still_loads():
    schema = parse_schema(
        """
tables:
  - name: silver.orders
observability:
  custom_checks:
    - sql: SELECT COUNT(*) FROM {table} WHERE amount < 0
      expect: 0
""",
        allow_raw_sql=True,
    )

    contracts = ContractExtractor().extract(schema, allow_raw_sql=True)

    assert len(contracts) == 1
    assert isinstance(contracts[0], CustomSqlCheck)
    assert contracts[0].sql == "SELECT COUNT(*) FROM {table} WHERE amount < 0"
    assert contracts[0].expect == 0


@pytest.mark.parametrize(
    "schema",
    [
        {"select_final": [["source", "renamed"]]},
        {"select_final": [{"source": "source", "target": "renamed"}]},
        {"select_final": ["published"]},
        {"select_final": [["source", "renamed"]], "keep_all_columns": True},
        {
            "aggregate": {
                "group_by": ["country"],
                "measures": [{"source": "amount", "target": "total", "func": "sum"}],
            }
        },
    ],
)
def test_observability_output_column_call_points_match(schema):
    assert _output_columns(schema) == _known_observability_output_columns(schema)
