"""The shared suite accepts the reference connector and catches each broken promise."""

import ast
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from skifer.core.connector import ConnectorCapabilities, ExecutionResult
from skifer.core.spark_connector import SparkConnector
from skifer.testing.connector_conformance import ConnectorConformance
from skifer.testing.normalize import _normalize, _rows
from tests.fakes.duckdb_connector import DuckDBConnector


class TestDuckDBConnectorConformance(ConnectorConformance):
    append_checks_types = True
    joins_caller_transaction = True

    def make_connector(self):
        return DuckDBConnector()


class ReadOnlyDuckDBConnector(DuckDBConnector):
    capabilities = ConnectorCapabilities("duckdb", frozenset())

    def write_table(self, fqn, select_sql, mode):
        raise ValueError(f"Write mode {mode!r} is not supported by this read-only connector")


class TestReadOnlyDuckDBConnectorConformance(ConnectorConformance):
    def make_connector(self):
        return ReadOnlyDuckDBConnector()

    def seed_table(self, connector, name, select_sql):
        target = _quote_relation(connector, name)
        connector.execute_sql_with_metadata(
            f"CREATE OR REPLACE TABLE {target} AS {select_sql}"
        )


class OverwriteOnlyDuckDBConnector(DuckDBConnector):
    capabilities = ConnectorCapabilities("duckdb", {"overwrite"})


class TestOverwriteOnlyDuckDBConnectorConformance(ConnectorConformance):
    joins_caller_transaction = True

    def make_connector(self):
        return OverwriteOnlyDuckDBConnector()


class AppendOnlyDuckDBConnector(DuckDBConnector):
    capabilities = ConnectorCapabilities("duckdb", {"append"})

    def write_table(self, fqn, select_sql, mode):
        if mode != "append":
            raise ValueError(f"Unsupported write mode {mode!r}")
        return super().write_table(fqn, select_sql, mode)


class TestAppendOnlyDuckDBConnectorConformance(ConnectorConformance):
    append_checks_types = True
    joins_caller_transaction = True

    def make_connector(self):
        return AppendOnlyDuckDBConnector()

    def seed_table(self, connector, name, select_sql):
        target = _quote_relation(connector, name)
        connector.execute_sql_with_metadata(
            f"CREATE OR REPLACE TABLE {target} AS {select_sql}"
        )


def test_duckdb_reference_connector_preserves_non_select_result_rows():
    connector = DuckDBConnector()
    try:
        explain = connector.execute_sql_with_metadata("EXPLAIN SELECT 1")
        explain_rows = connector.fetch_rows(explain.dataframe, 10)
        connector.execute_sql_with_metadata("CREATE TABLE returning_result (id INTEGER)")
        returning = connector.execute_sql_with_metadata(
            "INSERT INTO returning_result VALUES (7) RETURNING id"
        )
        returning_rows = connector.fetch_rows(returning.dataframe, 10)
    finally:
        connector.close()

    assert explain_rows
    assert set(explain_rows[0]) == {"explain_key", "explain_value"}
    assert returning_rows == [{"id": 7}]


def test_conformance_module_contains_no_assert_statements():
    module_path = Path(sys.modules[ConnectorConformance.__module__].__file__)
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    assert not any(isinstance(node, ast.Assert) for node in ast.walk(tree))


def test_conformance_checks_remain_active_under_optimized_python():
    repository = Path(__file__).resolve().parents[1]
    script = f"""
import sys
if not sys.flags.optimize:
    raise SystemExit("probe not optimized")
sys.path[:0] = [{str(repository)!r}, {str(repository / "src")!r}]

from skifer.testing.connector_conformance import ConnectorConformance
from tests.fakes.duckdb_connector import DuckDBConnector


class WrongOverwriteConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "overwrite":
            select_sql = "SELECT 999 AS id, 'wrong' AS label"
        return super().write_table(fqn, select_sql, mode)


class Suite(ConnectorConformance):
    append_checks_types = True
    joins_caller_transaction = True

    def make_connector(self):
        return WrongOverwriteConnector()


try:
    Suite().test_write_table_overwrites_then_reads_back()
except AssertionError as exc:
    expected = "[{{'id': 999, 'label': 'wrong'}}] != [{{'id': 2, 'label': 'replaced'}}]"
    if str(exc) != expected:
        raise SystemExit(f"unexpected conformance failure: {{type(exc).__name__}}: {{exc}}")
    raise SystemExit(0)
raise SystemExit("faulty connector passed the conformance check")
"""
    probe = subprocess.run(
        [sys.executable, "-O", "-I", "-c", script],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr


def _suite(connector_type=DuckDBConnector, **flags):
    class Suite(ConnectorConformance):
        append_checks_types = flags.get("append_checks_types", True)
        joins_caller_transaction = flags.get("joins_caller_transaction", True)
        supports_caller_transactions = flags.get("supports_caller_transactions", True)

        def make_connector(self):
            return connector_type()

    return Suite()


def _assert_detected(check: str, connector_type=DuckDBConnector, **flags):
    with pytest.raises(AssertionError):
        getattr(_suite(connector_type, **flags), check)()


def _quote_relation(connector, name):
    return ".".join(f'"{part}"' for part in connector.resolve_fqn(name).split("."))


def test_complete_duckdb_does_not_run_the_new_view_replacement_body(monkeypatch):
    def fail_if_called(self, fqn, select_sql):
        raise AssertionError("view replacement body ran")

    monkeypatch.setattr(DuckDBConnector, "create_or_replace_view", fail_if_called)
    TestDuckDBConnectorConformance().test_view_replaces_then_reads_back()


def test_spark_connector_does_not_run_the_new_view_replacement_body(monkeypatch):
    def fail_if_called(self, fqn, select_sql):
        raise AssertionError("view replacement body ran")

    monkeypatch.setattr(SparkConnector, "create_or_replace_view", fail_if_called)

    class Suite(ConnectorConformance):
        def make_connector(self):
            return SparkConnector(SimpleNamespace())

    Suite().test_view_replaces_then_reads_back()


def test_disabled_append_type_check_does_not_open_a_connector():
    class Suite(ConnectorConformance):
        append_checks_types = False

        def make_connector(self):
            raise AssertionError("connector opened")

    Suite().test_append_type_check_matches_declaration()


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


def test_conformance_detects_missing_caller_transaction_support_flag():
    _assert_detected(
        "test_declares_behavior_flags", supports_caller_transactions=None
    )


def test_conformance_detects_joining_unsupported_caller_transactions():
    _assert_detected(
        "test_declares_behavior_flags",
        supports_caller_transactions=False,
        joins_caller_transaction=True,
    )


def test_conformance_requires_append_flag_when_append_is_declared():
    class Suite(ConnectorConformance):
        joins_caller_transaction = True

        def make_connector(self):
            return AppendOnlyDuckDBConnector()

    with pytest.raises(AssertionError, match="append_checks_types"):
        Suite().test_declares_behavior_flags()


def test_conformance_requires_transaction_flags_when_a_mode_is_declared():
    class Suite(ConnectorConformance):
        append_checks_types = True

        def make_connector(self):
            return AppendOnlyDuckDBConnector()

    with pytest.raises(AssertionError, match="joins_caller_transaction"):
        Suite().test_declares_behavior_flags()


def test_conformance_rejects_non_boolean_optional_read_only_flag():
    class Suite(TestReadOnlyDuckDBConnectorConformance):
        joins_caller_transaction = "yes"

    with pytest.raises(AssertionError, match="must be boolean"):
        Suite().test_declares_behavior_flags()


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


class ConstantResolvedNameConnector(DuckDBConnector):
    def resolve_fqn(self, name):
        return "a.b.c"


class DefaultCatalogConnector(DuckDBConnector):
    def resolve_fqn(self, name):
        resolved = super().resolve_fqn(name)
        if len(resolved.split(".")) == 2:
            return f"default_catalog.{resolved}"
        return resolved


def test_conformance_detects_fqn_with_too_many_parts():
    _assert_detected(
        "test_resolve_fqn_accepts_one_to_three_parts", ExcessResolvedPartsConnector
    )


def test_conformance_detects_resolve_fqn_that_discards_requested_parts():
    _assert_detected(
        "test_resolve_fqn_accepts_one_to_three_parts", ConstantResolvedNameConnector
    )


def test_conformance_accepts_default_catalog_qualification():
    suite = _suite(DefaultCatalogConnector)
    suite.test_resolve_fqn_accepts_one_to_three_parts()


def test_conformance_detects_accepted_identifier_quotes():
    _assert_detected("test_resolve_fqn_refuses_quoted_names", PermissiveNameConnector)


def test_conformance_detects_accepted_empty_identifier_parts():
    _assert_detected("test_resolve_fqn_refuses_empty_or_excess_parts", PermissiveNameConnector)


class UnknownTableExistsConnector(DuckDBConnector):
    def table_exists(self, fqn):
        return True


class ExistingTableMissingConnector(DuckDBConnector):
    def table_exists(self, fqn):
        return False


def test_conformance_detects_unknown_table_reported_as_existing():
    _assert_detected(
        "test_catalog_reports_an_unknown_table_as_absent", UnknownTableExistsConnector
    )


def test_conformance_detects_created_table_reported_as_absent():
    _assert_detected(
        "test_catalog_reports_a_created_table_as_present",
        ExistingTableMissingConnector,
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


class IgnoredEmptyOverwriteConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "overwrite" and "WHERE 1 = 0" in select_sql:
            return None
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_overwrite_that_ignores_an_empty_result():
    _assert_detected(
        "test_write_table_overwrites_with_an_empty_result",
        IgnoredEmptyOverwriteConnector,
    )


class DropsThenFailsOverwriteConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "overwrite" and "failed_overwrite_missing" in select_sql:
            self.connection.execute(f"DROP TABLE {_quote_relation(self, fqn)}")
            raise ValueError("overwrite failed after dropping the target")
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_failed_overwrite_that_drops_the_target():
    _assert_detected(
        "test_failed_overwrite_preserves_existing_table",
        DropsThenFailsOverwriteConnector,
    )


class IgnoredAppendConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            return None
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_append_that_does_not_publish_the_select():
    _assert_detected("test_write_table_appends_to_an_existing_table", IgnoredAppendConnector)


class PermissiveAppendConnector(IgnoredAppendConnector):
    pass


class WritesDespiteReadOnlyDeclarationConnector(ReadOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        target = _quote_relation(self, fqn)
        self.connection.execute(f"CREATE OR REPLACE TABLE {target} AS {select_sql}")


class CreatesThenRefusesReadOnlyConnector(ReadOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        target = _quote_relation(self, fqn)
        self.connection.execute(f"CREATE OR REPLACE TABLE {target} AS {select_sql}")
        raise ValueError("write refused after creating the target")


class MutatesThenRefusesReadOnlyConnector(ReadOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if self.table_exists(fqn):
            self.connection.execute(
                f"UPDATE {_quote_relation(self, fqn)} SET id = 999"
            )
        raise ValueError("write refused after changing the target")


class AltersThenRefusesReadOnlyConnector(ReadOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if self.table_exists(fqn):
            self.connection.execute(
                f"ALTER TABLE {_quote_relation(self, fqn)} ADD COLUMN extra INTEGER"
            )
        raise ValueError("write refused after changing the target schema")


class CommitsThenRefusesReadOnlyConnector(ReadOnlyDuckDBConnector):
    committed = False

    def write_table(self, fqn, select_sql, mode):
        self.connection.execute("COMMIT")
        self.committed = True
        raise ValueError("write refused after committing the caller transaction")

    def execute_sql_with_metadata(self, sql):
        if self.committed and sql == "ROLLBACK":
            return ExecutionResult(dataframe=None)
        return super().execute_sql_with_metadata(sql)


class WrongReadOnlyRefusalConnector(ReadOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        raise RuntimeError("wrong refusal type")


class SilentAppendOverwriteOnlyConnector(OverwriteOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            return None
        return super().write_table(fqn, select_sql, mode)


class MutatesThenRefusesUndeclaredAppendConnector(OverwriteOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            if self.table_exists(fqn):
                self.connection.execute(
                    f"UPDATE {_quote_relation(self, fqn)} SET id = 999"
                )
            raise ValueError("append refused after changing the target")
        return super().write_table(fqn, select_sql, mode)


def _assert_read_only_refusal_detected(
    connector_type, check="test_write_table_overwrites_then_reads_back"
):
    class Suite(TestReadOnlyDuckDBConnectorConformance):
        def make_connector(self):
            return connector_type()

    with pytest.raises(AssertionError):
        getattr(Suite(), check)()


def test_conformance_detects_write_despite_read_only_declaration():
    _assert_read_only_refusal_detected(WritesDespiteReadOnlyDeclarationConnector)


def test_conformance_detects_read_only_refusal_after_target_creation():
    _assert_read_only_refusal_detected(CreatesThenRefusesReadOnlyConnector)


def test_conformance_detects_read_only_transaction_refusal_after_target_creation():
    _assert_read_only_refusal_detected(
        CreatesThenRefusesReadOnlyConnector,
        "test_publication_obeys_caller_transaction_declaration",
    )


def test_conformance_detects_read_only_refusal_after_target_mutation():
    _assert_read_only_refusal_detected(MutatesThenRefusesReadOnlyConnector)


def test_conformance_detects_read_only_refusal_after_schema_mutation():
    _assert_read_only_refusal_detected(AltersThenRefusesReadOnlyConnector)


def test_conformance_detects_read_only_refusal_after_committing_transaction():
    _assert_read_only_refusal_detected(
        CommitsThenRefusesReadOnlyConnector,
        "test_publication_obeys_caller_transaction_declaration",
    )


def test_conformance_detects_non_value_error_read_only_refusal():
    _assert_read_only_refusal_detected(WrongReadOnlyRefusalConnector)


def test_conformance_detects_accepted_undeclared_append():
    _assert_detected(
        "test_write_table_appends_to_an_existing_table",
        SilentAppendOverwriteOnlyConnector,
    )


def test_conformance_detects_mutation_before_undeclared_append_refusal():
    _assert_detected(
        "test_write_table_appends_to_an_existing_table",
        MutatesThenRefusesUndeclaredAppendConnector,
    )


def test_conformance_requires_a_seed_hook_without_overwrite():
    with pytest.raises(NotImplementedError, match="must override seed_table"):
        _suite(ReadOnlyDuckDBConnector).test_catalog_reports_a_created_table_as_present()


class MutatingRejectedAppendConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            self.connection.execute(
                f"UPDATE {_quote_relation(self, fqn)} SET id = 999"
            )
            raise ValueError("append refused after changing the target")
        return super().write_table(fqn, select_sql, mode)


class MutatingRejectedViewAppendConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "append":
            target = _quote_relation(self, fqn)
            self.connection.execute(f"DROP VIEW {target}")
            self.connection.execute(f"CREATE TABLE {target} AS SELECT 999 AS id")
            raise ValueError("append refused after replacing the view")
        return super().write_table(fqn, select_sql, mode)


class WrongViewDefinitionConnector(DuckDBConnector):
    def create_or_replace_view(self, fqn, select_sql):
        return super().create_or_replace_view(fqn, "SELECT 999 AS id")


def test_conformance_detects_append_to_an_absent_table():
    _assert_detected("test_append_refuses_an_absent_table", PermissiveAppendConnector)


def test_conformance_detects_append_to_a_view():
    _assert_detected("test_append_refuses_a_view", PermissiveAppendConnector)


def test_conformance_detects_a_view_that_does_not_publish_its_select():
    _assert_detected("test_append_refuses_a_view", WrongViewDefinitionConnector)


def test_conformance_detects_rejected_view_append_that_changes_the_view():
    _assert_detected(
        "test_append_refuses_a_view", MutatingRejectedViewAppendConnector
    )


def test_conformance_detects_append_with_additional_columns():
    _assert_detected("test_append_refuses_additional_columns", PermissiveAppendConnector)


def test_conformance_detects_rejected_extra_columns_that_change_the_table():
    _assert_detected(
        "test_append_refuses_additional_columns", MutatingRejectedAppendConnector
    )


def test_conformance_detects_append_with_missing_columns():
    _assert_detected("test_append_refuses_missing_columns", PermissiveAppendConnector)


def test_conformance_detects_rejected_missing_columns_that_change_the_table():
    _assert_detected(
        "test_append_refuses_missing_columns", MutatingRejectedAppendConnector
    )


class UntypedAppendConnector(DuckDBConnector):
    check_append_types = False


def test_conformance_detects_missing_declared_append_type_check():
    _assert_detected("test_append_type_check_matches_declaration", UntypedAppendConnector)


def test_conformance_detects_rejected_wrong_type_that_changes_the_table():
    _assert_detected(
        "test_append_type_check_matches_declaration", MutatingRejectedAppendConnector
    )


class UnknownModeConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        return super().write_table(fqn, select_sql, "overwrite")


class MutatingRejectedUnknownModeConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if mode == "unknown":
            if self.table_exists(fqn):
                self.connection.execute(
                    f"UPDATE {_quote_relation(self, fqn)} SET id = 999"
                )
            else:
                super().write_table(fqn, select_sql, "overwrite")
            raise ValueError("mode refused after changing the target")
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_an_accepted_unknown_write_mode():
    _assert_detected("test_write_table_refuses_an_unknown_mode", UnknownModeConnector)


def test_conformance_detects_rejected_unknown_mode_that_changes_the_table():
    _assert_detected(
        "test_write_table_refuses_an_unknown_mode",
        MutatingRejectedUnknownModeConnector,
    )


class UnvalidatedSqlConnector(DuckDBConnector):
    def create_or_replace_view(self, fqn, select_sql):
        return None

    def write_table(self, fqn, select_sql, mode):
        return None


class SideEffectingMultiStatementConnector(DuckDBConnector):
    def _execute_second_statement_then_refuse(self, select_sql):
        second = select_sql.split(";", 1)[1]
        self.connection.execute(second)
        raise ValueError("multiple statements refused after executing the second")

    def create_or_replace_view(self, fqn, select_sql):
        return self._execute_second_statement_then_refuse(select_sql)

    def write_table(self, fqn, select_sql, mode):
        return self._execute_second_statement_then_refuse(select_sql)


class SideEffectingMultiStatementAppendOnlyConnector(AppendOnlyDuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if ";" in select_sql:
            second = select_sql.split(";", 1)[1]
            self.connection.execute(second)
            raise ValueError("multiple statements refused after executing the second")
        return super().write_table(fqn, select_sql, mode)


class SideEffectingNonSelectConnector(DuckDBConnector):
    def _execute_then_refuse(self, select_sql):
        self.connection.execute(select_sql)
        raise ValueError("non-SELECT refused after execution")

    def create_or_replace_view(self, fqn, select_sql):
        return self._execute_then_refuse(select_sql)

    def write_table(self, fqn, select_sql, mode):
        return self._execute_then_refuse(select_sql)


def test_conformance_detects_non_select_view_definition():
    _assert_detected("test_view_refuses_a_non_select", UnvalidatedSqlConnector)


def test_conformance_detects_rejected_non_select_view_with_side_effect():
    _assert_detected("test_view_refuses_a_non_select", SideEffectingNonSelectConnector)


def test_conformance_detects_multi_statement_view_definition():
    _assert_detected("test_view_refuses_multiple_statements", UnvalidatedSqlConnector)


def test_conformance_detects_rejected_multi_statement_view_with_side_effect():
    _assert_detected(
        "test_view_refuses_multiple_statements", SideEffectingMultiStatementConnector
    )


def test_conformance_detects_non_select_table_definition():
    _assert_detected("test_table_refuses_a_non_select", UnvalidatedSqlConnector)


def test_conformance_detects_rejected_non_select_table_with_side_effect():
    _assert_detected("test_table_refuses_a_non_select", SideEffectingNonSelectConnector)


def test_conformance_detects_multi_statement_table_definition():
    _assert_detected("test_table_refuses_multiple_statements", UnvalidatedSqlConnector)


def test_conformance_detects_rejected_multi_statement_table_with_side_effect():
    _assert_detected(
        "test_table_refuses_multiple_statements", SideEffectingMultiStatementConnector
    )


def test_append_only_branch_detects_multi_statement_side_effect_before_refusal():
    class Suite(TestAppendOnlyDuckDBConnectorConformance):
        def make_connector(self):
            return SideEffectingMultiStatementAppendOnlyConnector()

    with pytest.raises(AssertionError):
        Suite().test_table_refuses_multiple_statements()


class CommittingConnector(DuckDBConnector):
    committed = False

    def write_table(self, fqn, select_sql, mode):
        result = super().write_table(fqn, select_sql, mode)
        if "transaction_absent" in fqn:
            self.connection.execute("COMMIT")
            self.committed = True
        return result

    def execute_sql_with_metadata(self, sql):
        if self.committed and sql == "ROLLBACK":
            return ExecutionResult(dataframe=None)
        return super().execute_sql_with_metadata(sql)


class CommittingThenRefusingConnector(DuckDBConnector):
    committed = False

    def write_table(self, fqn, select_sql, mode):
        if "transaction_absent" in fqn:
            self.connection.execute("COMMIT")
            self.committed = True
            raise ValueError("publication refused after committing the caller transaction")
        return super().write_table(fqn, select_sql, mode)

    def execute_sql_with_metadata(self, sql):
        if self.committed and sql == "ROLLBACK":
            return ExecutionResult(dataframe=None)
        return super().execute_sql_with_metadata(sql)


class CreatesThenRefusesCallerTransactionConnector(DuckDBConnector):
    in_caller_transaction = False

    def execute_sql_with_metadata(self, sql):
        if sql == "BEGIN":
            result = super().execute_sql_with_metadata(sql)
            self.in_caller_transaction = True
            return result
        if sql == "ROLLBACK":
            try:
                return super().execute_sql_with_metadata(sql)
            finally:
                self.in_caller_transaction = False
        return super().execute_sql_with_metadata(sql)

    def write_table(self, fqn, select_sql, mode):
        if self.in_caller_transaction:
            self.connection.execute(
                f"CREATE OR REPLACE TABLE {_quote_relation(self, fqn)} AS {select_sql}"
            )
            raise ValueError("publication refused after creating the target")
        return super().write_table(fqn, select_sql, mode)


class NonAtomicTransactionlessConnector(DuckDBConnector):
    def write_table(self, fqn, select_sql, mode):
        if "atomic_transactionless_missing" in select_sql:
            self.connection.execute(f"DROP TABLE {_quote_relation(self, fqn)}")
        return super().write_table(fqn, select_sql, mode)


def test_conformance_detects_commit_of_the_caller_transaction():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration", CommittingConnector
    )


def test_conformance_detects_join_when_transaction_refusal_is_declared():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration",
        joins_caller_transaction=False,
    )


def test_conformance_detects_commit_before_declared_transaction_refusal():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration",
        CommittingThenRefusingConnector,
        joins_caller_transaction=False,
    )


def test_conformance_detects_uncommitted_mutation_before_transaction_refusal():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration",
        CreatesThenRefusesCallerTransactionConnector,
        joins_caller_transaction=False,
    )


def test_conformance_accepts_atomic_publication_without_caller_transactions():
    suite = _suite(supports_caller_transactions=False)
    suite.test_publication_obeys_caller_transaction_declaration()


def test_conformance_detects_non_atomic_transactionless_publication():
    _assert_detected(
        "test_publication_obeys_caller_transaction_declaration",
        NonAtomicTransactionlessConnector,
        supports_caller_transactions=False,
    )


def test_conformance_uses_overridable_caller_transaction_statements():
    executed = []

    class RecordingConnector(DuckDBConnector):
        def execute_sql_with_metadata(self, sql):
            executed.append(sql)
            translations = {
                "BEGIN TRANSACTION": "BEGIN",
                "ROLLBACK TRANSACTION": "ROLLBACK",
            }
            return super().execute_sql_with_metadata(translations.get(sql, sql))

    class Suite(ConnectorConformance):
        append_checks_types = True
        joins_caller_transaction = True
        caller_begin_sql = "BEGIN TRANSACTION"
        caller_rollback_sql = "ROLLBACK TRANSACTION"

        def make_connector(self):
            return RecordingConnector()

    Suite().test_publication_obeys_caller_transaction_declaration()

    assert ConnectorConformance.caller_begin_sql == "BEGIN"
    assert ConnectorConformance.caller_rollback_sql == "ROLLBACK"
    assert "BEGIN TRANSACTION" in executed
    assert "ROLLBACK TRANSACTION" in executed
    assert "BEGIN" not in executed
    assert "ROLLBACK" not in executed


class ConformanceSentinel(BaseException):
    pass


def test_conformance_assert_raises_does_not_swallow_base_exceptions():
    def raise_sentinel():
        raise ConformanceSentinel

    with pytest.raises(ConformanceSentinel):
        ConnectorConformance._assert_raises(ValueError, raise_sentinel)


class CleanupBaseExceptionConnector(DuckDBConnector):
    rollback_count = 0

    def execute_sql_with_metadata(self, sql):
        if sql == "ROLLBACK":
            self.rollback_count += 1
            if self.rollback_count == 2:
                raise ConformanceSentinel
        return super().execute_sql_with_metadata(sql)


def test_conformance_transaction_cleanup_does_not_swallow_base_exceptions():
    with pytest.raises(ConformanceSentinel):
        suite = _suite(CleanupBaseExceptionConnector)
        suite.test_publication_obeys_caller_transaction_declaration()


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


class ShortRowsConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return super().fetch_rows(result, max(limit - 1, 0))


def test_conformance_detects_too_few_rows_when_limit_is_available():
    _assert_detected("test_fetch_rows_is_bounded", ShortRowsConnector)


class PaddedRowsConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        rows = super().fetch_rows(result, limit)
        while len(rows) < limit:
            rows.append({"id": 999})
        return rows


def test_conformance_detects_too_many_rows_when_result_is_shorter_than_limit():
    _assert_detected("test_fetch_rows_is_bounded", PaddedRowsConnector)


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


class MissingSelectedKeyConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return [{"Identifier": 1}]


def test_conformance_detects_rows_missing_a_selected_column_key():
    _assert_detected(
        "test_fetch_rows_returns_dicts_with_string_keys", MissingSelectedKeyConnector
    )


class NegativeLimitConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        if limit < 0:
            return []
        return super().fetch_rows(result, limit)


def test_conformance_detects_accepted_negative_limit():
    _assert_detected("test_fetch_rows_refuses_a_negative_limit", NegativeLimitConnector)


class DuplicateOverwritingConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        if limit < 0:
            raise ValueError("limit must be non-negative")
        columns = list(result.columns)
        return [
            dict(zip(columns, row, strict=True))
            for row in result.limit(limit).fetchall()
        ]


def test_conformance_detects_duplicate_column_overwrite():
    _assert_detected(
        "test_fetch_rows_refuses_duplicate_column_names",
        DuplicateOverwritingConnector,
    )


class NonemptyZeroLimitConnector(DuckDBConnector):
    def fetch_rows(self, result, limit):
        return super().fetch_rows(result, max(limit, 1))


def test_conformance_detects_nonempty_zero_limit():
    _assert_detected("test_fetch_rows_honors_zero_limit", NonemptyZeroLimitConnector)


def test_conformance_relation_suffix_is_unique_per_suite_instance():
    first = _suite()
    second = _suite()
    first_target = first._relation_name("target")
    assert first_target.endswith(first._conformance_suffix)
    assert second._relation_name("target") != first_target


def test_importing_testing_in_a_fresh_interpreter_loads_no_test_or_database_framework():
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import skifer.testing; "
            "assert 'pytest' not in sys.modules; assert 'duckdb' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr
