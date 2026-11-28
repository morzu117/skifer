"""The shared suite accepts the reference connector and catches each broken promise."""

from types import SimpleNamespace

import pytest

from skifer.core.connector import ConnectorCapabilities, ExecutionResult
from skifer.testing.connector_conformance import ConnectorConformance
from skifer.testing.normalize import _normalize, _rows
from tests.fakes.duckdb_connector import DuckDBConnector


class TestDuckDBConnectorConformance(ConnectorConformance):
    append_checks_types = True
    joins_caller_transaction = True

    def make_connector(self):
        return DuckDBConnector()


def _suite(connector_type=DuckDBConnector, **flags):
    class Suite(ConnectorConformance):
        append_checks_types = flags.get("append_checks_types", True)
        joins_caller_transaction = flags.get("joins_caller_transaction", True)

        def make_connector(self):
            return connector_type()

    return Suite()


def _assert_detected(check: str, connector_type=DuckDBConnector, **flags):
    with pytest.raises(AssertionError):
        getattr(_suite(connector_type, **flags), check)()


def test_normalization_is_the_connector_parity_normalization():
    assert str(_normalize(1.25)) == "1.250000000"
    assert _rows([(2, "b"), (1, "a")], ["id", "label"], ["label", "id"]) == [
        ("a", _normalize(1)),
        ("b", _normalize(2)),
    ]
    with pytest.raises(AssertionError, match="Unsupported parity value type"):
        _normalize(object())


def test_conformance_detects_missing_behavior_flags():
    _assert_detected("test_declares_behavior_flags", append_checks_types=None)


@pytest.mark.parametrize(
    "missing_method",
    [
        "execute_sql_with_metadata",
        "fetch_rows",
        "table_exists",
        "write_table",
    ],
    ids=["execution", "rows", "catalog", "publication"],
)
def test_conformance_detects_each_missing_protocol(missing_method):
    broken = type(
        f"Missing{missing_method.title()}",
        (DuckDBConnector,),
        {missing_method: None},
    )
    _assert_detected("test_implements_all_four_contracts", broken)


class InvalidCapabilitiesConnector(DuckDBConnector):
    capabilities = SimpleNamespace(
        dialect="duckdb",
        writes=frozenset({"overwrite", "append"}),
        contract_version=1,
    )


def test_conformance_detects_noncanonical_capabilities():
    _assert_detected("test_capabilities_are_valid", InvalidCapabilitiesConnector)


class OldContractConnector(DuckDBConnector):
    capabilities = ConnectorCapabilities(
        "duckdb", {"overwrite", "append"}, contract_version=0
    )


def test_conformance_detects_wrong_contract_version():
    _assert_detected("test_contract_version_is_current", OldContractConnector)


class PermissiveNameConnector(DuckDBConnector):
    def resolve_fqn(self, name):
        return name


class ExcessResolvedPartsConnector(DuckDBConnector):
    def resolve_fqn(self, name):
        return f"catalog.schema.extra.{name.rsplit('.', 1)[-1]}"


def test_conformance_detects_fqn_with_too_many_parts():
    _assert_detected(
        "test_resolve_fqn_accepts_one_to_three_parts", ExcessResolvedPartsConnector
    )


def test_conformance_detects_accepted_identifier_quotes():
    _assert_detected("test_resolve_fqn_refuses_quoted_names", PermissiveNameConnector)


def test_conformance_detects_accepted_empty_identifier_parts():
    _assert_detected("test_resolve_fqn_refuses_empty_or_excess_parts", PermissiveNameConnector)


class UnknownTableExistsConnector(DuckDBConnector):
    def table_exists(self, fqn):
        return True


def test_conformance_detects_unknown_table_reported_as_existing():
    _assert_detected(
        "test_catalog_reports_an_unknown_table_as_absent", UnknownTableExistsConnector
    )


class UnknownColumnsConnector(DuckDBConnector):
    def columns(self, fqn):
        return []


def test_conformance_detects_unknown_columns_without_lookup_error():
    _assert_detected("test_catalog_refuses_columns_for_an_unknown_table", UnknownColumnsConnector)


class InvalidColumnsConnector(DuckDBConnector):
    def columns(self, fqn):
        return [{"name": "id"}]


def test_conformance_detects_noncanonical_column_information():
    _assert_detected("test_catalog_returns_column_information", InvalidColumnsConnector)


class WrongOverwriteConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "overwrite":
            select_sql = "SELECT 999 AS id, 'wrong' AS label"
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_overwrite_that_does_not_publish_the_select():
    _assert_detected("test_write_table_overwrites_then_reads_back", WrongOverwriteConnector)


class IgnoredAppendConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            return None
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_append_that_does_not_publish_the_select():
    _assert_detected("test_write_table_appends_to_an_existing_table", IgnoredAppendConnector)


class PermissiveAppendConnector(IgnoredAppendConnector):
    pass


def test_conformance_detects_append_to_an_absent_table():
    _assert_detected("test_append_refuses_an_absent_table", PermissiveAppendConnector)


def test_conformance_detects_append_to_a_view():
    _assert_detected("test_append_refuses_a_view", PermissiveAppendConnector)


def test_conformance_detects_append_with_additional_columns():
    _assert_detected("test_append_refuses_additional_columns", PermissiveAppendConnector)


def test_conformance_detects_append_with_missing_columns():
    _assert_detected("test_append_refuses_missing_columns", PermissiveAppendConnector)


class UntypedAppendConnector(DuckDBConnector):
    check_append_types = False


def test_conformance_detects_missing_declared_append_type_check():
    _assert_detected("test_append_type_check_matches_declaration", UntypedAppendConnector)


class UnknownModeConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        return super().write_table(fqn, select_sql, "overwrite")


def test_conformance_detects_an_accepted_unknown_write_mode():
    _assert_detected("test_write_table_refuses_an_unknown_mode", UnknownModeConnector)


class UnvalidatedSqlConnector(DuckDBConnector):
    def create_or_replace_view(self, fqn, select_sql):
        return None

    def write_table(self, fqn, select_sql, mode):
        return None


def test_conformance_detects_non_select_view_definition():
    _assert_detected("test_view_refuses_a_non_select", UnvalidatedSqlConnector)


def test_conformance_detects_multi_statement_view_definition():
    _assert_detected("test_view_refuses_multiple_statements", UnvalidatedSqlConnector)


def test_conformance_detects_non_select_table_definition():
    _assert_detected("test_table_refuses_a_non_select", UnvalidatedSqlConnector)


def test_conformance_detects_multi_statement_table_definition():
    _assert_detected("test_table_refuses_multiple_statements", UnvalidatedSqlConnector)


class CommittingConnector(DuckDBConnector):
    committed = False

    def write_table(self, fqn, select_sql, mode):
        result = super().write_table(fqn, select_sql, mode)
        self.connection.execute("COMMIT")
        self.committed = True
        return result

    def execute_sql_with_metadata(self, sql):
        if self.committed and sql == "ROLLBACK":
            return ExecutionResult(dataframe=None)
        return super().execute_sql_with_metadata(sql)


def test_conformance_detects_commit_of_the_caller_transaction():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration", CommittingConnector
    )


def test_conformance_detects_join_when_transaction_refusal_is_declared():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration",
        joins_caller_transaction=False,
    )


class InventedStatementIdConnector(DuckDBConnector):
    def execute_sql_with_metadata(self, sql):
        result = super().execute_sql_with_metadata(sql)
        return ExecutionResult(result.dataframe, statement_id=123)


def test_conformance_detects_non_string_statement_id():
    _assert_detected(
        "test_statement_id_is_platform_issued_or_absent", InventedStatementIdConnector
    )


class UnboundedRowsConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return super().fetch_rows(result, limit + 1)


def test_conformance_detects_unbounded_fetch_rows():
    _assert_detected("test_fetch_rows_is_bounded", UnboundedRowsConnector)


class TupleRowsConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return tuple(super().fetch_rows(result, limit))


def test_conformance_detects_non_list_fetch_rows():
    _assert_detected("test_fetch_rows_returns_a_list", TupleRowsConnector)


class TupleEntryConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return [(1,)]


def test_conformance_detects_non_dict_rows():
    _assert_detected("test_fetch_rows_returns_dicts_with_string_keys", TupleEntryConnector)


class NonStringKeyConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return [{1: "value"}]


def test_conformance_detects_non_string_row_keys():
    _assert_detected("test_fetch_rows_returns_dicts_with_string_keys", NonStringKeyConnector)


class NegativeLimitConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        if limit < 0:
            return []
        return super().fetch_rows(result, limit)


def test_conformance_detects_accepted_negative_limit():
    _assert_detected("test_fetch_rows_refuses_a_negative_limit", NegativeLimitConnector)


class NonemptyZeroLimitConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return super().fetch_rows(result, max(limit, 1))


def test_conformance_detects_nonempty_zero_limit():
    _assert_detected("test_fetch_rows_honors_zero_limit", NonemptyZeroLimitConnector)
