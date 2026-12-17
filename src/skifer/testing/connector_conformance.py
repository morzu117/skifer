"""Reusable connector contract checks with no test-runner dependency."""

from contextlib import contextmanager
from typing import Any, Iterator
from uuid import uuid4

from skifer.core.connector import (
    CONTRACT_VERSION,
    CatalogContract,
    ColumnInfo,
    ConnectorCapabilities,
    ExecutionContract,
    ExecutionResult,
    PublicationContract,
    RowsContract,
)


def _check(condition: bool, message: str | None = None) -> None:
    if condition:
        return
    if message is None:
        raise AssertionError
    raise AssertionError(message)


def _check_equal(actual: Any, expected: Any, message: str | None = None) -> None:
    if actual == expected:
        return
    detail = f"{actual!r} != {expected!r}"
    if message is not None:
        detail = f"{detail}: {message}"
    raise AssertionError(detail)


class ConnectorConformance:
    """Base test suite for implementations of Skifer's connector contract.

    Subclasses provide a fresh connector from :meth:`make_connector`, pointing
    at a disposable namespace.  When ``overwrite`` is not declared, subclasses
    also override :meth:`seed_table` to create catalog fixtures through an
    auxiliary channel; the default hook deliberately refuses because it cannot
    seed through the connector contract.  A connector declaring ``append``
    declares whether append validates types.  A connector declaring any write
    mode declares whether publication joins caller transactions and whether the
    platform supports them.  Optional flags on other connectors must still be
    boolean and consistent.  The methods deliberately use only explicit checks
    and ``try``/``except`` so any test runner can collect or call them, including
    under optimized Python.
    Platforms without caller-side multi-statement transactions declare that
    limitation separately.
    Platforms with different caller transaction syntax
    override :attr:`caller_begin_sql` and :attr:`caller_rollback_sql`.
    """

    append_checks_types: bool
    joins_caller_transaction: bool
    supports_caller_transactions: bool = True
    caller_begin_sql: str = "BEGIN"
    caller_rollback_sql: str = "ROLLBACK"

    def make_connector(self):
        """Return a fresh connector whose catalog may be changed by one check."""
        raise NotImplementedError

    def seed_table(self, connector, name: str, select_sql: str) -> None:
        """Create a table fixture without testing a write mode's behavior."""
        if "overwrite" not in connector.capabilities.writes:
            raise NotImplementedError(
                f"{type(self).__name__} must override seed_table() because its "
                "connector does not declare overwrite; seed fixtures through an "
                "auxiliary channel"
            )
        connector.write_table(name, select_sql, "overwrite")

    @contextmanager
    def _connector(self) -> Iterator[Any]:
        connector = self.make_connector()
        try:
            yield connector
        finally:
            close = getattr(connector, "close", None)
            if callable(close):
                close()

    @staticmethod
    def _assert_raises(error_type, function, *args) -> Exception:
        try:
            function(*args)
        except error_type as exc:
            return exc
        except Exception as exc:
            raise AssertionError(
                f"Expected {error_type.__name__}, got {type(exc).__name__}: {exc}"
            ) from exc
        raise AssertionError(f"Expected {error_type.__name__} to be raised")

    @staticmethod
    def _assert_literal_fqn(value: str, requested: str) -> None:
        _check(
            isinstance(value, str),
            f"resolve_fqn returned {type(value).__name__}, not str",
        )
        parts = value.split(".")
        _check(
            1 <= len(parts) <= 3,
            f"Expected one to three FQN parts, got {value!r}",
        )
        _check(
            all(part.strip() for part in parts),
            f"Expected non-empty FQN parts, got {value!r}",
        )
        _check(
            not any(char in value for char in "`\"'[]"),
            f"Expected an unquoted FQN, got {value!r}",
        )
        requested_parts = requested.split(".")
        _check(
            parts[-len(requested_parts) :] == requested_parts,
            f"Expected {requested!r} as an exact suffix of resolved FQN {value!r}",
        )

    @staticmethod
    def _execute(connector, sql: str) -> ExecutionResult:
        result = connector.execute_sql_with_metadata(sql)
        _check(
            isinstance(result, ExecutionResult),
            "execute_sql_with_metadata must return ExecutionResult",
        )
        return result

    def _read_rows(self, connector, sql: str, limit: int = 10) -> list[dict[str, Any]]:
        result = self._execute(connector, sql)
        return connector.fetch_rows(result.dataframe, limit)

    def _relation_name(self, role: str) -> str:
        suffix = getattr(self, "_conformance_suffix", None)
        if suffix is None:
            suffix = uuid4().hex
            self._conformance_suffix = suffix
        return f"skifer_conformance_{role}_{suffix}"

    def _make_two_column_table(self, connector, name: str) -> None:
        self.seed_table(
            connector,
            name,
            "SELECT 1 AS id, 'first' AS label",
        )

    def _two_column_rows(self, connector, name: str) -> list[dict[str, Any]]:
        return self._read_rows(
            connector,
            f"SELECT id, label FROM {connector.resolve_fqn(name)} ORDER BY id",
        )

    def _assert_undeclared_write_refused(self, connector, mode: str) -> None:
        """Prove refusal leaves the target and known side-effect names unchanged.

        The catalog contract has no object-listing operation, so absence of
        side effects can only be checked for the target and names embedded in
        the submitted SQL.
        """
        _check(
            mode not in connector.capabilities.writes,
            f"Expected {mode!r} not to be declared",
        )

        absent = self._relation_name(f"refused_{mode}_absent")
        self._assert_raises(
            ValueError,
            connector.write_table,
            absent,
            "SELECT 2 AS id, 'changed' AS label",
            mode,
        )
        _check(connector.table_exists(absent) is False)

        existing = self._relation_name(f"refused_{mode}_existing")
        self._make_two_column_table(connector, existing)
        rows_before = self._two_column_rows(connector, existing)
        columns_before = [
            (column.name, column.type) for column in connector.columns(existing)
        ]
        self._assert_raises(
            ValueError,
            connector.write_table,
            existing,
            "SELECT 2 AS id, 'changed' AS label",
            mode,
        )
        _check(connector.table_exists(existing) is True)
        _check_equal(self._two_column_rows(connector, existing), rows_before)
        _check_equal(
            [(column.name, column.type) for column in connector.columns(existing)],
            columns_before,
        )

        target = self._relation_name(f"refused_{mode}_multi_target")
        side_effect = self._relation_name(f"refused_{mode}_side_effect")
        self._assert_raises(
            ValueError,
            connector.write_table,
            target,
            "SELECT 3 AS id, 'changed' AS label; "
            f"CREATE TABLE {connector.resolve_fqn(side_effect)} AS SELECT 4 AS id",
            mode,
        )
        _check(connector.table_exists(target) is False)
        _check(connector.table_exists(side_effect) is False)

    def test_declares_behavior_flags(self):
        with self._connector() as connector:
            writes = connector.capabilities.writes
        missing = object()
        append_checks_types = getattr(self, "append_checks_types", missing)
        joins = getattr(self, "joins_caller_transaction", missing)
        supports = getattr(self, "supports_caller_transactions", missing)

        if "append" in writes:
            _check(
                append_checks_types is not missing,
                "append_checks_types is required when append is supported",
            )
            _check(isinstance(self.append_checks_types, bool))
        else:
            _check(
                append_checks_types is missing
                or isinstance(append_checks_types, bool),
                "append_checks_types must be boolean when declared",
            )
            _check(
                append_checks_types is missing,
                "append_checks_types must be declared if and only if append is supported",
            )
        if writes:
            _check(
                joins is not missing,
                "joins_caller_transaction is required when writes are supported",
            )
            _check(
                supports is not missing,
                "supports_caller_transactions is required when writes are supported",
            )
            _check(isinstance(self.joins_caller_transaction, bool))
            _check(isinstance(self.supports_caller_transactions, bool))
            _check(
                self.supports_caller_transactions
                or not self.joins_caller_transaction,
                "joins_caller_transaction cannot be true when caller transactions "
                "are unsupported",
            )
        else:
            for name, value in (
                ("joins_caller_transaction", joins),
                ("supports_caller_transactions", supports),
            ):
                _check(
                    value is missing or isinstance(value, bool),
                    f"{name} must be boolean when declared",
                )
            _check(
                supports is not False or joins is not True,
                "joins_caller_transaction cannot be true when caller transactions "
                "are unsupported",
            )

    def test_implements_all_four_contracts(self):
        with self._connector() as connector:
            for contract in (
                ExecutionContract,
                RowsContract,
                CatalogContract,
                PublicationContract,
            ):
                _check(
                    isinstance(connector, contract),
                    f"{type(connector).__name__} does not implement {contract.__name__}",
                )

    def test_optional_engine_version(self):
        from skifer.core.connector import execution_engine_version

        with self._connector() as connector:
            _check(bool(execution_engine_version(connector)))

    def test_capabilities_are_valid(self):
        with self._connector() as connector:
            _check(isinstance(connector.capabilities, ConnectorCapabilities))

    def test_contract_version_is_current(self):
        with self._connector() as connector:
            _check_equal(connector.capabilities.contract_version, CONTRACT_VERSION)

    def test_resolve_fqn_accepts_one_to_three_parts(self):
        with self._connector() as connector:
            for name in ("table_name", "schema_name.table_name", "catalog.schema.table_name"):
                self._assert_literal_fqn(connector.resolve_fqn(name), name)

    def test_resolve_fqn_refuses_quoted_names(self):
        with self._connector() as connector:
            for name in ('"table_name"', "'table_name'", "`table_name`", "[table_name]"):
                self._assert_raises(ValueError, connector.resolve_fqn, name)

    def test_resolve_fqn_refuses_empty_or_excess_parts(self):
        with self._connector() as connector:
            for name in ("", ".table_name", "schema_name.", "catalog..table_name", "a.b.c.d"):
                self._assert_raises(ValueError, connector.resolve_fqn, name)

    def test_catalog_reports_an_unknown_table_as_absent(self):
        with self._connector() as connector:
            unknown = self._relation_name("unknown")
            _check(connector.table_exists(unknown) is False)

    def test_catalog_reports_a_created_table_as_present(self):
        with self._connector() as connector:
            target = self._relation_name("existing")
            self._make_two_column_table(connector, target)
            _check(connector.table_exists(target) is True)

    def test_catalog_refuses_columns_for_an_unknown_table(self):
        with self._connector() as connector:
            self._assert_raises(
                LookupError,
                connector.columns,
                self._relation_name("unknown_columns"),
            )

    def test_catalog_returns_column_information(self):
        with self._connector() as connector:
            target = self._relation_name("columns")
            self._make_two_column_table(connector, target)
            columns = connector.columns(target)
            _check(isinstance(columns, list))
            _check(bool(columns))
            _check(all(isinstance(column, ColumnInfo) for column in columns))
            _check_equal(
                [column.name.lower() for column in columns], ["id", "label"]
            )

    def test_view_replaces_then_reads_back(self):
        with self._connector() as connector:
            # Existing append-capable suites already exercised view publication
            # before Plan 48.3; keep their historical verdicts unchanged.
            if "append" in connector.capabilities.writes:
                return
            view = self._relation_name("replace_view")
            connector.create_or_replace_view(view, "SELECT 1 AS id")
            select = f"SELECT id FROM {connector.resolve_fqn(view)}"
            _check_equal(self._read_rows(connector, select), [{"id": 1}])
            connector.create_or_replace_view(view, "SELECT 2 AS id")
            _check_equal(self._read_rows(connector, select), [{"id": 2}])

    def test_write_table_overwrites_then_reads_back(self):
        with self._connector() as connector:
            if "overwrite" not in connector.capabilities.writes:
                self._assert_undeclared_write_refused(connector, "overwrite")
                return
            target = self._relation_name("overwrite")
            self._make_two_column_table(connector, target)
            connector.write_table(
                target,
                "SELECT 2 AS id, 'replaced' AS label",
                "overwrite",
            )
            rows = self._two_column_rows(connector, target)
            _check_equal(rows, [{"id": 2, "label": "replaced"}])

    def test_write_table_overwrites_with_an_empty_result(self):
        with self._connector() as connector:
            if "overwrite" not in connector.capabilities.writes:
                return
            target = self._relation_name("empty_overwrite")
            connector.write_table(
                target,
                "SELECT 1 AS id, 'first' AS label "
                "UNION ALL SELECT 2, 'second'",
                "overwrite",
            )
            _check_equal(len(self._two_column_rows(connector, target)), 2)

            connector.write_table(
                target,
                "SELECT 3 AS id, 'empty' AS label WHERE 1 = 0",
                "overwrite",
            )

            _check(connector.table_exists(target) is True)
            _check_equal(
                [column.name.lower() for column in connector.columns(target)],
                ["id", "label"],
            )
            _check_equal(self._two_column_rows(connector, target), [])

    def test_failed_overwrite_preserves_existing_table(self):
        with self._connector() as connector:
            if "overwrite" not in connector.capabilities.writes:
                return
            target = self._relation_name("failed_overwrite_target")
            missing = self._relation_name("failed_overwrite_missing")
            self._make_two_column_table(connector, target)
            rows_before = self._two_column_rows(connector, target)
            columns_before = [
                (column.name, column.type) for column in connector.columns(target)
            ]

            self._assert_raises(
                Exception,
                connector.write_table,
                target,
                f"SELECT * FROM {connector.resolve_fqn(missing)}",
                "overwrite",
            )

            _check(connector.table_exists(target) is True)
            _check_equal(self._two_column_rows(connector, target), rows_before)
            _check_equal(
                [(column.name, column.type) for column in connector.columns(target)],
                columns_before,
            )
            _check(connector.table_exists(missing) is False)

    def test_write_table_appends_to_an_existing_table(self):
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                self._assert_undeclared_write_refused(connector, "append")
                return
            target = self._relation_name("append")
            self._make_two_column_table(connector, target)
            connector.write_table(
                target,
                "SELECT 2 AS id, 'second' AS label",
                "append",
            )
            rows = self._two_column_rows(connector, target)
            _check_equal(
                rows,
                [
                    {"id": 1, "label": "first"},
                    {"id": 2, "label": "second"},
                ],
            )

    def test_append_refuses_an_absent_table(self):
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                return
            target = self._relation_name("absent_append")
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT 1 AS id",
                "append",
            )

    def test_append_refuses_a_view(self):
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                return
            view = self._relation_name("append_view")
            connector.create_or_replace_view(view, "SELECT 1 AS id")
            select = f"SELECT id FROM {connector.resolve_fqn(view)}"
            before = self._read_rows(connector, select)
            _check_equal(before, [{"id": 1}])
            self._assert_raises(
                ValueError,
                connector.write_table,
                view,
                "SELECT 2 AS id",
                "append",
            )
            _check_equal(self._read_rows(connector, select), before)

    def test_append_refuses_additional_columns(self):
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                return
            target = self._relation_name("append_extra")
            self._make_two_column_table(connector, target)
            before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT 2 AS id, 'second' AS label, 3 AS extra",
                "append",
            )
            _check_equal(self._two_column_rows(connector, target), before)

    def test_append_refuses_missing_columns(self):
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                return
            target = self._relation_name("append_missing")
            self._make_two_column_table(connector, target)
            before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT 2 AS id",
                "append",
            )
            _check_equal(self._two_column_rows(connector, target), before)

    def test_append_type_check_matches_declaration(self):
        if not getattr(self, "append_checks_types", False):
            return
        with self._connector() as connector:
            if "append" not in connector.capabilities.writes:
                return
            target = self._relation_name("append_type")
            self._make_two_column_table(connector, target)
            before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT '2' AS id, 'second' AS label",
                "append",
            )
            _check_equal(self._two_column_rows(connector, target), before)

    def test_write_table_refuses_an_unknown_mode(self):
        with self._connector() as connector:
            target = self._relation_name("unknown_mode")
            self._make_two_column_table(connector, target)
            before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT 2 AS id, 'changed' AS label",
                "unknown",
            )
            _check_equal(self._two_column_rows(connector, target), before)

    def test_view_refuses_a_non_select(self):
        with self._connector() as connector:
            view = self._relation_name("non_select_view")
            side_effect = self._relation_name("non_select_view_side_effect")
            self._assert_raises(
                ValueError,
                connector.create_or_replace_view,
                view,
                f"CREATE TABLE {connector.resolve_fqn(side_effect)} (id INTEGER)",
            )
            _check(connector.table_exists(view) is False)
            _check(connector.table_exists(side_effect) is False)

    def test_view_refuses_multiple_statements(self):
        with self._connector() as connector:
            view = self._relation_name("multi_view")
            side_effect = self._relation_name("multi_view_side_effect")
            self._assert_raises(
                ValueError,
                connector.create_or_replace_view,
                view,
                "SELECT 1 AS id; "
                f"CREATE TABLE {connector.resolve_fqn(side_effect)} AS SELECT 2 AS id",
            )
            _check(connector.table_exists(view) is False)
            _check(connector.table_exists(side_effect) is False)

    def test_table_refuses_a_non_select(self):
        with self._connector() as connector:
            target = self._relation_name("non_select_table")
            side_effect = self._relation_name("non_select_table_side_effect")
            mode = "overwrite"
            before = None
            if "overwrite" not in connector.capabilities.writes:
                if "append" in connector.capabilities.writes:
                    mode = "append"
                    self._make_two_column_table(connector, target)
                    before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                f"CREATE TABLE {connector.resolve_fqn(side_effect)} (id INTEGER)",
                mode,
            )
            if before is None:
                _check(connector.table_exists(target) is False)
            else:
                _check_equal(self._two_column_rows(connector, target), before)
            _check(connector.table_exists(side_effect) is False)

    def test_table_refuses_multiple_statements(self):
        with self._connector() as connector:
            target = self._relation_name("multi_table")
            side_effect = self._relation_name("multi_table_side_effect")
            mode = "overwrite"
            before = None
            if "overwrite" not in connector.capabilities.writes:
                if "append" in connector.capabilities.writes:
                    mode = "append"
                    self._make_two_column_table(connector, target)
                    before = self._two_column_rows(connector, target)
            self._assert_raises(
                ValueError,
                connector.write_table,
                target,
                "SELECT 1 AS id; "
                f"CREATE TABLE {connector.resolve_fqn(side_effect)} AS SELECT 2 AS id",
                mode,
            )
            if before is None:
                _check(connector.table_exists(target) is False)
            else:
                _check_equal(self._two_column_rows(connector, target), before)
            _check(connector.table_exists(side_effect) is False)

    def test_publication_obeys_caller_transaction_declaration(self):
        with self._connector() as connector:
            writes = connector.capabilities.writes
            if not writes:
                if self.supports_caller_transactions is False:
                    self._assert_undeclared_write_refused(connector, "overwrite")
                    return
                marker = self._relation_name("read_only_transaction_marker")
                absent = self._relation_name("read_only_transaction_absent")
                existing = self._relation_name("read_only_transaction_existing")
                marker_fqn = connector.resolve_fqn(marker)
                self._execute(connector, f"CREATE TABLE {marker_fqn} (id INTEGER)")
                self._make_two_column_table(connector, existing)
                rows_before = self._two_column_rows(connector, existing)
                columns_before = [
                    (column.name, column.type)
                    for column in connector.columns(existing)
                ]
                self._execute(connector, self.caller_begin_sql)
                try:
                    self._execute(connector, f"INSERT INTO {marker_fqn} VALUES (1)")
                    self._assert_raises(
                        ValueError,
                        connector.write_table,
                        absent,
                        "SELECT 1 AS id",
                        "overwrite",
                    )
                    _check(connector.table_exists(absent) is False)
                    _check_equal(
                        self._read_rows(connector, f"SELECT id FROM {marker_fqn}"),
                        [{"id": 1}],
                    )
                    self._assert_raises(
                        ValueError,
                        connector.write_table,
                        existing,
                        "SELECT 2 AS id, 'changed' AS label",
                        "overwrite",
                    )
                    _check(connector.table_exists(existing) is True)
                    _check_equal(self._two_column_rows(connector, existing), rows_before)
                    _check_equal(
                        [
                            (column.name, column.type)
                            for column in connector.columns(existing)
                        ],
                        columns_before,
                    )
                    _check_equal(
                        self._read_rows(connector, f"SELECT id FROM {marker_fqn}"),
                        [{"id": 1}],
                    )
                    self._execute(connector, self.caller_rollback_sql)
                    _check_equal(
                        self._read_rows(connector, f"SELECT id FROM {marker_fqn}"),
                        [],
                    )
                    _check(connector.table_exists(absent) is False)
                    _check(connector.table_exists(existing) is True)
                    _check_equal(self._two_column_rows(connector, existing), rows_before)
                    _check_equal(
                        [
                            (column.name, column.type)
                            for column in connector.columns(existing)
                        ],
                        columns_before,
                    )
                finally:
                    try:
                        self._execute(connector, self.caller_rollback_sql)
                    except Exception:
                        pass
                return
            mode = "overwrite" if "overwrite" in writes else "append"
            if not self.supports_caller_transactions:
                target = self._relation_name("atomic_transactionless_target")
                missing = self._relation_name("atomic_transactionless_missing")
                self._make_two_column_table(connector, target)
                before = self._two_column_rows(connector, target)
                self._assert_raises(
                    Exception,
                    connector.write_table,
                    target,
                    f"SELECT * FROM {connector.resolve_fqn(missing)}",
                    mode,
                )
                _check(connector.table_exists(target) is True)
                _check_equal(self._two_column_rows(connector, target), before)
                return

            marker = self._relation_name("transaction_marker")
            absent = self._relation_name("transaction_absent")
            existing = self._relation_name("transaction_existing")
            marker_fqn = connector.resolve_fqn(marker)
            self._execute(connector, f"CREATE TABLE {marker_fqn} (id INTEGER)")
            self._make_two_column_table(connector, existing)
            rows_before = self._two_column_rows(connector, existing)
            columns_before = [
                (column.name, column.type) for column in connector.columns(existing)
            ]
            self._execute(connector, self.caller_begin_sql)
            try:
                self._execute(connector, f"INSERT INTO {marker_fqn} VALUES (1)")
                if self.joins_caller_transaction:
                    connector.write_table(
                        existing if mode == "append" else absent,
                        "SELECT 2 AS id, 'second' AS label",
                        mode,
                    )
                else:
                    self._assert_raises(
                        ValueError,
                        connector.write_table,
                        absent,
                        "SELECT 2 AS id, 'changed' AS label",
                        mode,
                    )
                    _check(connector.table_exists(absent) is False)
                    _check_equal(
                        self._read_rows(connector, f"SELECT id FROM {marker_fqn}"),
                        [{"id": 1}],
                    )
                    self._assert_raises(
                        ValueError,
                        connector.write_table,
                        existing,
                        "SELECT 2 AS id, 'changed' AS label",
                        mode,
                    )
                    _check(connector.table_exists(existing) is True)
                    _check_equal(self._two_column_rows(connector, existing), rows_before)
                    _check_equal(
                        [
                            (column.name, column.type)
                            for column in connector.columns(existing)
                        ],
                        columns_before,
                    )
                    _check_equal(
                        self._read_rows(connector, f"SELECT id FROM {marker_fqn}"),
                        [{"id": 1}],
                    )
                self._execute(connector, self.caller_rollback_sql)
                _check(connector.table_exists(marker) is True)
                _check_equal(
                    self._read_rows(connector, f"SELECT id FROM {marker_fqn}"), []
                )
                _check(connector.table_exists(absent) is False)
                _check(connector.table_exists(existing) is True)
                _check_equal(self._two_column_rows(connector, existing), rows_before)
                _check_equal(
                    [
                        (column.name, column.type)
                        for column in connector.columns(existing)
                    ],
                    columns_before,
                )
            finally:
                try:
                    self._execute(connector, self.caller_rollback_sql)
                except Exception:
                    pass

    def test_statement_id_is_platform_issued_or_absent(self):
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS id")
            _check(result.statement_id is None or isinstance(result.statement_id, str))

    def test_fetch_rows_is_bounded(self):
        with self._connector() as connector:
            result = self._execute(
                connector,
                "SELECT 1 AS id UNION ALL SELECT 2 AS id UNION ALL SELECT 3 AS id",
            )
            rows = connector.fetch_rows(result.dataframe, 2)
            _check_equal(len(rows), 2)
            result = self._execute(connector, "SELECT 1 AS id")
            rows = connector.fetch_rows(result.dataframe, 3)
            _check_equal(len(rows), 1)

    def test_fetch_rows_returns_a_list(self):
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS id")
            _check(isinstance(connector.fetch_rows(result.dataframe, 1), list))

    def test_fetch_rows_returns_dicts_with_string_keys(self):
        """Match row keys to selected columns without assuming identifier case."""
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS Identifier, 'first' AS Label")
            rows = connector.fetch_rows(result.dataframe, 1)
            _check(bool(rows))
            _check(all(isinstance(row, dict) for row in rows))
            _check(all(isinstance(key, str) for row in rows for key in row))
            # Connector backends may preserve or fold identifier case.
            for row in rows:
                _check_equal(
                    {key.lower() for key in row}, {"identifier", "label"}
                )

    def test_fetch_rows_refuses_a_negative_limit(self):
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS id")
            self._assert_raises(ValueError, connector.fetch_rows, result.dataframe, -1)

    def test_fetch_rows_refuses_duplicate_column_names(self):
        """Compare the exact column names returned by the platform."""
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS id, 2 AS id")
            self._assert_raises(ValueError, connector.fetch_rows, result.dataframe, 1)

    def test_fetch_rows_honors_zero_limit(self):
        with self._connector() as connector:
            result = self._execute(connector, "SELECT 1 AS id")
            _check_equal(connector.fetch_rows(result.dataframe, 0), [])
