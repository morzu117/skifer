"""Pure Python structural contracts for thin SQL connectors."""

from dataclasses import FrozenInstanceError
from typing import Any, get_type_hints

import pytest

from skifer.core.connector import (
    CONTRACT_VERSION, CatalogContract, ColumnInfo, ConnectorCapabilities,
    ExecutionContract, ExecutionResult, PublicationContract, RowsContract,
    WRITE_MODES,
)


class MinimalConnector:
    def execute_sql_with_metadata(self, sql):
        return ExecutionResult(dataframe=[])

    def fetch_rows(self, result, limit):
        if limit < 0:
            raise ValueError("limit must be non-negative")
        return [dict(row) for row in result[:limit]]

    def table_exists(self, fqn):
        return True

    def columns(self, fqn):
        return [ColumnInfo("id", "integer")]

    def resolve_fqn(self, name):
        return f"main.{name}"

    def create_or_replace_view(self, fqn, select_sql):
        pass

    def write_table(self, fqn, select_sql, mode):
        pass


class LegacyConnector:
    def execute_sql_with_metadata(self, sql):
        return ExecutionResult(dataframe=[])

    def table_exists(self, fqn):
        return True

    def columns(self, fqn):
        return [ColumnInfo("id", "integer")]

    def resolve_fqn(self, name):
        return f"main.{name}"

    def create_or_replace_view(self, fqn, select_sql):
        pass

    def write_table(self, fqn, select_sql, mode):
        pass


@pytest.mark.parametrize(
    "contract",
    [ExecutionContract, CatalogContract, PublicationContract],
)
def test_legacy_connector_keeps_satisfying_pre_v1_contracts(contract):
    connector = LegacyConnector()
    assert isinstance(connector, contract)
    assert not isinstance(connector, RowsContract)


def test_fetch_rows_only_connector_satisfies_only_rows_contract():
    class FetchRowsOnly:
        def fetch_rows(self, result, limit):
            return [dict(row) for row in result[:limit]]

    connector = FetchRowsOnly()
    assert isinstance(connector, RowsContract)
    assert not isinstance(connector, ExecutionContract)
    assert not isinstance(connector, CatalogContract)
    assert not isinstance(connector, PublicationContract)


@pytest.mark.parametrize(
    "contract",
    [ExecutionContract, RowsContract, CatalogContract, PublicationContract],
)
def test_minimal_connector_satisfies_contract(contract):
    assert isinstance(MinimalConnector(), contract)
    assert not isinstance(object(), contract)


def test_execution_result_compatibility_export():
    from skifer.semantic.evidence import ExecutionResult as SemanticExecutionResult
    from skifer.semantic import ExecutionResult as PublicExecutionResult

    assert SemanticExecutionResult is PublicExecutionResult is ExecutionResult
    assert ExecutionResult([]).metadata == {}
    assert ExecutionResult([]).metadata is not ExecutionResult([]).metadata


def test_execution_result_statement_id_defaults_to_none():
    assert ExecutionResult(dataframe=[]).statement_id is None


def test_capabilities_validate_dialect_and_are_frozen():
    with pytest.raises(ValueError, match="oracle"):
        ConnectorCapabilities("oracle", frozenset())
    capabilities = ConnectorCapabilities("duckdb", frozenset(WRITE_MODES))
    assert capabilities.contract_version == CONTRACT_VERSION == 1
    with pytest.raises(FrozenInstanceError):
        capabilities.dialect = "snowflake"
    assert ColumnInfo("id", "integer").nullable is None


def test_capabilities_freeze_caller_write_modes():
    writes = {"append"}
    capabilities = ConnectorCapabilities("duckdb", writes)
    writes.add("overwrite")
    assert isinstance(capabilities.writes, frozenset)
    assert capabilities.writes == frozenset({"append"})


@pytest.mark.parametrize("writes", [{"upsert"}, {"append", "merge"}])
def test_capabilities_refuse_unknown_write_modes(writes):
    with pytest.raises(ValueError, match="Unsupported write modes"):
        ConnectorCapabilities("duckdb", writes)


def test_publication_write_mode_annotation():
    from typing import get_args, get_type_hints
    from skifer.core.connector import WriteMode

    assert get_args(WriteMode) == WRITE_MODES
    assert get_type_hints(PublicationContract.write_table)["mode"] == WriteMode


def test_rows_contract_has_bounded_native_row_signature():
    assert get_type_hints(RowsContract.fetch_rows) == {
        "result": Any,
        "limit": int,
        "return": list[dict[str, Any]],
    }
    connector = MinimalConnector()
    assert connector.fetch_rows([{"id": 1}, {"id": 2}], 1) == [{"id": 1}]
    with pytest.raises(ValueError, match="non-negative"):
        connector.fetch_rows([], -1)


def test_capabilities_accept_explicit_contract_version():
    capabilities = ConnectorCapabilities("snowflake", {"append"}, contract_version=2)
    assert capabilities.contract_version == 2


def test_capabilities_accept_fabric_dialect():
    capabilities = ConnectorCapabilities("fabric", {"append"})
    assert capabilities.dialect == "fabric"
    assert capabilities.writes == frozenset({"append"})
