"""
Tests for SchemaInterpreter (plan17-2.3).

Verifies that process_schema, get_select_expressions, and _apply_business_rules
in SchemaInterpreter produce the same results as the delegating methods on SkiferEngine.
"""
from unittest.mock import MagicMock

import pytest
from pyspark.sql import functions as F

from skifer.core.context import ExecutionContext
from skifer.core.interpreter import SchemaInterpreter
from skifer.core.registry import RuleRegistry, RuleSpec
from skifer.core.spark_backend import SparkBackend


@RuleRegistry.register_rule(kind="transform")
def _strict_raw_expr_rule(df):
    return df.withColumn("raw_value", F.expr("amount * 2"))


@RuleRegistry.register_rule(kind="transform")
def _strict_compliant_rule(df):
    return df


@RuleRegistry.register_loader()
def _strict_raw_loader(config, backend=None, **kwargs):
    return F.expr("SELECT * FROM source")


def _restore_strict_policy_probes():
    RuleRegistry._rules["_strict_raw_expr_rule"] = RuleSpec(
        name="_strict_raw_expr_rule",
        func=_strict_raw_expr_rule,
        kind="transform",
    )
    RuleRegistry._rules["_strict_compliant_rule"] = RuleSpec(
        name="_strict_compliant_rule",
        func=_strict_compliant_rule,
        kind="transform",
    )
    RuleRegistry._loaders["_strict_raw_loader"] = _strict_raw_loader


@pytest.fixture
def mock_backend():
    b = MagicMock()
    b.col.side_effect = lambda name: MagicMock(name=f"col({name})")
    b.lit.side_effect = lambda v: MagicMock(name=f"lit({v})")
    return b


@pytest.fixture
def ctx():
    c = ExecutionContext()
    c.env = "test"
    c.config = {}
    c.is_job_execution = True
    c.schema_suffix = ""
    return c


@pytest.fixture
def interpreter(mock_backend, ctx):
    return SchemaInterpreter(backend=mock_backend, context=ctx)


# ---------------------------------------------------------------------------
# get_select_expressions
# ---------------------------------------------------------------------------

class TestGetSelectExpressions:
    def test_empty_field_list_returns_empty(self, interpreter):
        result = interpreter.get_select_expressions([])
        assert result == []

    def test_simple_field_no_ops(self, interpreter, mock_backend):
        col_mock = MagicMock()
        col_mock.alias.return_value = col_mock
        mock_backend.col.side_effect = None
        mock_backend.col.return_value = col_mock

        result = interpreter.get_select_expressions([["amount", "amount_out", []]])
        assert len(result) == 1
        col_mock.alias.assert_called_once_with("amount_out")

    def test_compact_when_chain_valid(self, interpreter, mock_backend):
        """Compact [when:..., then:..., else:...] should produce a when expression."""
        cond = MagicMock()
        then_val = MagicMock()
        else_val = MagicMock()
        chained = MagicMock()
        chained.alias.return_value = chained
        mock_backend.apply_op.side_effect = [cond, then_val, else_val]
        mock_backend.otherwise.return_value = chained
        mock_backend.when.return_value = MagicMock()

        result = interpreter.get_select_expressions([
            ["status", "label", ["when:equals:A", "then:lit:Active", "else:lit:Unknown"]]
        ])
        assert len(result) == 1

    def test_compact_when_chain_missing_else_raises(self, interpreter):
        with pytest.raises(ValueError, match="else:"):
            interpreter.get_select_expressions([
                ["status", "label", ["when:equals:A", "then:lit:Active"]]
            ])

    def test_compact_when_chain_extra_op_raises(self, interpreter):
        with pytest.raises(ValueError, match="3 elements"):
            interpreter.get_select_expressions([
                ["status", "label", ["when:equals:A", "then:lit:Active", "else:lit:X", "extra"]]
            ])

    def test_dict_form_when_conditions(self, interpreter, mock_backend):
        """Dict-form {source, target, ops:[{when,then},{else}]} should delegate to when_chain."""
        cond = MagicMock()
        then_val = MagicMock()
        else_val = MagicMock()
        chained = MagicMock()
        chained.alias.return_value = chained
        mock_backend.apply_op.side_effect = [cond, then_val, else_val]
        mock_backend.when_chain.return_value = chained

        config = {
            "source": "status",
            "target": "status_label",
            "ops": [
                {"when": "equals:DONE", "then": "lit:Paid"},
                {"else": "lit:Unknown"},
            ],
        }
        result = interpreter.get_select_expressions([config])
        assert len(result) == 1
        mock_backend.when_chain.assert_called_once()


# ---------------------------------------------------------------------------
# _apply_business_rules
# ---------------------------------------------------------------------------

class TestApplyBusinessRules:
    def test_empty_rules_returns_df_unchanged(self, interpreter):
        df = MagicMock()
        result = interpreter._apply_business_rules(df, [])
        assert result is df

    def test_unfused_raises_on_projection_returning_non_dict(self, interpreter):
        from skifer.core.registry import RuleRegistry

        @RuleRegistry.register_rule()
        def _bad_proj(df):
            return "not a dict"  # wrong return type

        df = MagicMock()
        with pytest.raises(TypeError, match="kind='projection'"):
            interpreter._apply_business_rules(df, ["_bad_proj"], fuse_rules=False)


# ---------------------------------------------------------------------------
# process_schema — delegation smoke tests
# ---------------------------------------------------------------------------

class TestProcessSchema:
    def test_runtime_strict_refuses_before_partial_expansion(
        self,
        interpreter,
        mock_backend,
        ctx,
        monkeypatch,
    ):
        from skifer.core.authoring_policy import AuthoringPolicyError

        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        expand_partials = MagicMock()
        monkeypatch.setattr(interpreter, "_expand_partials", expand_partials)
        schema = {
            "partials": [
                {
                    "alias": "prepared",
                    "resolved_path": "/tmp/child.yaml",
                    "schema": {
                        "tables": [{"name": "source.orders"}],
                        "select_final": [
                            {
                                "source": "status",
                                "target": "label",
                                "ops": [
                                    {
                                        "when": "equals:DONE",
                                        "then": "expr:upper(status)",
                                    }
                                ],
                            }
                        ],
                    },
                }
            ],
            "tables": [{"name": "prepared"}],
            "keep_all_columns": True,
        }

        with pytest.raises(AuthoringPolicyError):
            interpreter.process_schema(schema)

        expand_partials.assert_not_called()
        assert mock_backend.mock_calls == []

    def test_selected_uninspectable_rule_refused_before_read(
        self,
        interpreter,
        mock_backend,
        ctx,
        monkeypatch,
    ):
        from skifer.core.authoring_policy import AuthoringPolicyError

        RuleRegistry.register_rule(name="_strict_opaque")(len)
        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        expand_partials = MagicMock()
        monkeypatch.setattr(interpreter, "_expand_partials", expand_partials)
        root = {
            "tables": [{"name": "orders"}],
            "business_rules": ["_strict_opaque"],
            "keep_all_columns": True,
        }
        partial = {
            "partials": [
                {
                    "alias": "prepared",
                    "schema": root,
                }
            ],
            "tables": [{"name": "prepared"}],
            "keep_all_columns": True,
        }

        for schema, expected_path in (
            (root, "business_rules[0]"),
            (partial, "partials[0]:business_rules[0]"),
        ):
            with pytest.raises(AuthoringPolicyError) as exc_info:
                interpreter.process_schema(schema)
            assert [(issue.code, issue.path) for issue in exc_info.value.issues] == [
                ("rule.unverifiable", expected_path)
            ]
            assert "_strict_opaque" in str(exc_info.value)
            assert "Rewrite the rule with Column operations" in str(exc_info.value)
            expand_partials.assert_not_called()
            assert mock_backend.mock_calls == []

    def test_selected_raw_rule_refused_before_read(
        self,
        interpreter,
        mock_backend,
        ctx,
    ):
        from skifer.core.authoring_policy import AuthoringPolicyError

        _restore_strict_policy_probes()
        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        schema = {
            "tables": [{"name": "orders"}],
            "business_rules": ["_strict_raw_expr_rule"],
            "keep_all_columns": True,
        }

        with pytest.raises(AuthoringPolicyError) as exc_info:
            interpreter.process_schema(schema)

        assert [(issue.code, issue.path) for issue in exc_info.value.issues] == [
            ("rule.raw_sql", "business_rules[0]")
        ]
        assert mock_backend.mock_calls == []

    def test_selected_compliant_rule_executes_and_unselected_raw_rule_is_ignored(
        self,
        interpreter,
        mock_backend,
        ctx,
        monkeypatch,
    ):
        import skifer.core.rule_policy as rule_policy

        _restore_strict_policy_probes()
        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        df = MagicMock()
        compliant_calls = []
        verdict_calls = []
        compliant_rule = RuleRegistry.get_rule("_strict_compliant_rule")
        original_verdict = rule_policy.verdict_for_callable

        def compliant_spy(frame):
            compliant_calls.append(frame)
            return compliant_rule.func(frame)

        def verdict_spy(func, *, rule_name, project_root=None):
            verdict_calls.append(rule_name)
            if rule_name == "_strict_compliant_rule":
                func = compliant_rule.func
            return original_verdict(
                func,
                rule_name=rule_name,
                project_root=project_root,
            )

        monkeypatch.setitem(
            RuleRegistry._rules,
            "_strict_compliant_rule",
            RuleSpec(
                name="_strict_compliant_rule",
                func=compliant_spy,
                kind="transform",
            ),
        )
        monkeypatch.setattr(rule_policy, "verdict_for_callable", verdict_spy)
        schema = {
            "tables": [{"name": "orders"}],
            "business_rules": ["_strict_compliant_rule"],
            "keep_all_columns": True,
        }

        result = interpreter.process_schema(schema, dataframes_in={"orders": df})

        assert result is df
        assert compliant_calls == [df]
        assert verdict_calls == ["_strict_compliant_rule"]
        assert "_strict_raw_expr_rule" in RuleRegistry.list_rules()
        assert mock_backend.mock_calls == []

    def test_selected_raw_loader_refused_at_function_name_before_read(
        self,
        interpreter,
        mock_backend,
        ctx,
    ):
        from skifer.core.authoring_policy import AuthoringPolicyError

        _restore_strict_policy_probes()
        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        schema = {
            "tables": [
                {
                    "name": "loaded_orders",
                    "source_type": "loader",
                    "function_name": "_strict_raw_loader",
                }
            ],
            "keep_all_columns": True,
        }

        with pytest.raises(AuthoringPolicyError) as exc_info:
            interpreter.process_schema(schema)

        assert [(issue.code, issue.path) for issue in exc_info.value.issues] == [
            ("rule.raw_sql", "tables[0].function_name")
        ]
        assert mock_backend.mock_calls == []

    def test_raw_rule_refusal_is_identical_for_fused_and_sequential_execution(
        self,
        interpreter,
        mock_backend,
        ctx,
        monkeypatch,
    ):
        import skifer.core.rule_policy as rule_policy

        from skifer.core.authoring_policy import AuthoringPolicyError
        from skifer.core.rule_executor import RuleExecutor

        _restore_strict_policy_probes()
        ctx.config = {"environments": {"test": {"allow_raw_sql": False}}}
        df = MagicMock()
        rule_calls = []
        executor_calls = []
        raw_rule = RuleRegistry.get_rule("_strict_raw_expr_rule")
        original_execute = RuleExecutor.execute
        original_verdict = rule_policy.verdict_for_callable

        def rule_spy(frame):
            rule_calls.append(frame)
            return raw_rule.func(frame)

        def execute_spy(executor, frame, stages):
            executor_calls.append((frame, stages))
            return original_execute(executor, frame, stages)

        def verdict_spy(func, *, rule_name, project_root=None):
            if rule_name == "_strict_raw_expr_rule":
                func = raw_rule.func
            return original_verdict(
                func,
                rule_name=rule_name,
                project_root=project_root,
            )

        monkeypatch.setitem(
            RuleRegistry._rules,
            "_strict_raw_expr_rule",
            RuleSpec(
                name="_strict_raw_expr_rule",
                func=rule_spy,
                kind="transform",
            ),
        )
        monkeypatch.setattr(RuleExecutor, "execute", execute_spy)
        monkeypatch.setattr(rule_policy, "verdict_for_callable", verdict_spy)
        schema = {
            "tables": [{"name": "orders"}],
            "business_rules": ["_strict_raw_expr_rule"],
            "keep_all_columns": True,
        }
        refusals = []

        for fuse_rules in (True, False):
            with pytest.raises(AuthoringPolicyError) as exc_info:
                interpreter.process_schema(schema, dataframes_in={"orders": df})
            refusals.append(
                [(issue.code, issue.path) for issue in exc_info.value.issues]
            )
            assert rule_calls == []
            assert executor_calls == []

        assert refusals[0] == refusals[1]
        assert refusals[0] == [("rule.raw_sql", "business_rules[0]")]

        ctx.config = {"environments": {"test": {}}}
        monkeypatch.setattr(F, "expr", lambda expression: expression)
        for expected_calls, fuse_rules in enumerate((True, False), start=1):
            result = interpreter._apply_business_rules(
                df,
                ["_strict_raw_expr_rule"],
                fuse_rules=fuse_rules,
            )
            assert result is df.withColumn.return_value
            assert len(rule_calls) == expected_calls

        assert len(executor_calls) == 1
        assert mock_backend.mock_calls == []

    def test_default_strict_analyzes_selected_rules(
        self,
        interpreter,
        mock_backend,
        ctx,
        monkeypatch,
    ):
        import skifer.core.rule_policy as rule_policy

        _restore_strict_policy_probes()
        calls = []
        original = rule_policy.verdict_for_callable

        def spy(*args, **kwargs):
            calls.append((args, kwargs))
            return original(*args, **kwargs)

        monkeypatch.setattr(rule_policy, "verdict_for_callable", spy)
        ctx.config = {"environments": {"test": {}}}
        df = MagicMock()
        schema = {
            "tables": [{"name": "orders"}],
            "business_rules": ["_strict_compliant_rule"],
            "keep_all_columns": True,
        }

        assert interpreter.process_schema(schema, dataframes_in={"orders": df}) is df
        assert len(calls) == 1
        assert calls[0][1]["rule_name"] == "_strict_compliant_rule"
        assert mock_backend.mock_calls == []

    def test_no_tables_raises(self, interpreter):
        with pytest.raises(ValueError, match="No tables loaded"):
            interpreter.process_schema({"tables": []})

    def test_dataframes_in_used_directly(self, interpreter, mock_backend):
        """When dataframes_in is supplied the loader path is skipped."""
        df = MagicMock()
        mock_backend.select.return_value = df
        result = interpreter.process_schema(
            {"tables": [{"name": "orders", "alias": "orders"}]},
            dataframes_in={"orders": df},
        )
        mock_backend.read_table.assert_not_called()
        assert result is df

    def test_keep_all_and_select_final_mutually_exclusive(self, interpreter, mock_backend):
        df = MagicMock()
        with pytest.raises(ValueError, match="mutually exclusive"):
            interpreter.process_schema(
                {
                    "tables": [{"name": "t", "alias": "t"}],
                    "keep_all_columns": True,
                    "select_final": [["x", "x", []]],
                },
                dataframes_in={"t": df},
            )


# ---------------------------------------------------------------------------
# Plan 43 — post-join 'where:' is NOT equivalent to a table-level 'filter:'
# across an outer join. Run on a real Spark session (not a mock/fake) because
# this is exactly the kind of NULL/outer-join semantics a simulated backend
# can get subtly wrong — the whole reason the block exists has to be proven,
# not assumed.
# ---------------------------------------------------------------------------

class TestWherePostJoinFilterOnRealSpark:
    @pytest.fixture
    def spark_interpreter(self, spark):
        backend = SparkBackend(spark=spark, is_local=True)
        ctx = ExecutionContext()
        ctx.env = "test"
        ctx.config = {}
        ctx.is_job_execution = True
        ctx.schema_suffix = ""
        return SchemaInterpreter(backend=backend, context=ctx)

    @pytest.fixture
    def orders_and_refunds(self, spark):
        # order 1 has a REJECTED refund, order 2 an APPROVED refund,
        # order 3 has no refund row at all.
        orders = spark.createDataFrame(
            [(1,), (2,), (3,)], ["order_id"]
        )
        refunds = spark.createDataFrame(
            [(1, "REJECTED"), (2, "APPROVED")], ["order_id", "status"]
        )
        return orders, refunds

    def _schema(self, extra: dict) -> dict:
        base = {
            "tables": [
                {"name": "orders", "alias": "o"},
                {"name": "refunds", "alias": "r"},
            ],
            "join": [
                {"table_from": "o", "table_to": "r", "on_from": "order_id", "on_to": "order_id", "type": "left"}
            ],
            "keep_all_columns": True,
        }
        base.update(extra)
        return base

    def test_table_level_filter_pushed_before_join_keeps_every_order(
        self, spark_interpreter, orders_and_refunds
    ):
        """Filtering 'refunds' to APPROVED BEFORE the join only narrows what can
        match — every order is still an unmatched left row otherwise kept."""
        orders, refunds = orders_and_refunds
        schema = self._schema(
            {"tables": [
                {"name": "orders", "alias": "o"},
                {"name": "refunds", "alias": "r", "filter": [{"column": "status", "operator": "equals", "value": "APPROVED"}]},
            ]}
        )
        result = spark_interpreter.process_schema(
            schema, dataframes_in={"orders": orders, "refunds": refunds}
        )
        assert {row["order_id"] for row in result.collect()} == {1, 2, 3}

    def test_where_after_join_drops_every_order_without_an_approved_refund(
        self, spark_interpreter, orders_and_refunds
    ):
        """The SAME predicate, applied post-join via 'where:', collapses the left
        join back to an inner join on it: order 1 (REJECTED) and order 3 (no
        refund, so 'status' is NULL) are both dropped — only order 2 survives."""
        orders, refunds = orders_and_refunds
        schema = self._schema(
            {"where": [{"column": "status", "operator": "equals", "value": "APPROVED"}]}
        )
        result = spark_interpreter.process_schema(
            schema, dataframes_in={"orders": orders, "refunds": refunds}
        )
        assert {row["order_id"] for row in result.collect()} == {2}

    def test_where_groups_or_of_ands_after_join(self, spark_interpreter, orders_and_refunds):
        orders, refunds = orders_and_refunds
        schema = self._schema(
            {
                "where_groups": [
                    [{"column": "status", "operator": "equals", "value": "APPROVED"}],
                    [{"column": "order_id", "operator": "equals", "value": "3"}],
                ]
            }
        )
        result = spark_interpreter.process_schema(
            schema, dataframes_in={"orders": orders, "refunds": refunds}
        )
        assert {row["order_id"] for row in result.collect()} == {2, 3}


# ---------------------------------------------------------------------------
# Plan 47.3 — a declared table that no join references is only warned about on
# the DataFrame path (historical behaviour kept); the SQL path refuses it.
# ---------------------------------------------------------------------------

class TestUnjoinedTableWarning:
    def test_unjoined_table_is_named_in_a_warning(self, interpreter, caplog):
        orders, customers = MagicMock(), MagicMock()
        with caplog.at_level("WARNING", logger="skifer.core.interpreter"):
            interpreter.process_schema(
                {"tables": [{"name": "orders", "alias": "ord"},
                            {"name": "customers", "alias": "cust"}],
                 "keep_all_columns": True},
                dataframes_in={"orders": orders, "customers": customers},
            )
        warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert any("'cust'" in w and "never joined" in w for w in warnings), warnings
        assert not any("'ord'" in w for w in warnings)

    def test_joined_tables_raise_no_warning(self, interpreter, mock_backend, caplog):
        orders, customers = MagicMock(), MagicMock()
        mock_backend.join.return_value = MagicMock()
        with caplog.at_level("WARNING", logger="skifer.core.interpreter"):
            interpreter.process_schema(
                {"tables": [{"name": "orders", "alias": "ord"},
                            {"name": "customers", "alias": "cust"}],
                 "join": [{"table_from": ["ord", "customer_id"],
                           "table_to": ["cust", "customer_id"]}],
                 "keep_all_columns": True},
                dataframes_in={"orders": orders, "customers": customers},
            )
        assert not [r for r in caplog.records if "never joined" in r.getMessage()]
