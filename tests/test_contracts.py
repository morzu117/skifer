"""Tests for observability contract extraction."""
from skifer.core.schema_loader import parse_schema
from skifer.observability.checks import LoadFreshnessCheck
from skifer.observability.checks import CustomSqlCheck, ViolationCountCheck
from skifer.observability.contracts import ContractExtractor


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
"""
    )

    contracts = ContractExtractor().extract(schema)

    assert isinstance(contracts[0], ViolationCountCheck)
    assert contracts[0].name == "negative_amount"
    assert contracts[0].max_violations == 2
    assert contracts[0].severity == "critical"
    assert isinstance(contracts[1], CustomSqlCheck)
    assert contracts[1].expect == 0
