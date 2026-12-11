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


def test_connector_refuses_violation_check_before_execution():
    from unittest.mock import Mock
    from skifer.observability.checks import evaluate_with_connector

    db = Mock()
    check = ViolationCountCheck("orders", name="negative_amount")
    with pytest.raises(ValueError) as error:
        evaluate_with_connector(check, db, "stage.orders")
    assert str(error.value) == "Certified publication does not support check 'negative_amount'"
    db.execute_sql_with_metadata.assert_not_called()


def test_connector_preflight_refuses_auto_extracted_volume_variation():
    from unittest.mock import Mock
    from skifer.observability.checks import require_portable_checks, evaluate_with_connector

    schema = parse_schema("""
tables:
  - name: silver.orders
observability:
  volume: {min_rows: 1, variation_threshold: 0.3}
""")
    checks = ContractExtractor().extract(schema)
    assert [type(check).__name__ for check in checks] == ["VolumeCheck", "VolumeVariationCheck"]
    db = Mock()
    with pytest.raises(ValueError) as error:
        require_portable_checks(checks)
        for check in checks:
            evaluate_with_connector(check, db, "stage.orders")
    assert str(error.value) == "Certified publication does not support check 'VolumeVariationCheck'"
    db.execute_sql_with_metadata.assert_not_called()
