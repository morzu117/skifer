from __future__ import annotations

import runpy
import textwrap
import subprocess
import sys
from pathlib import Path

import pytest

from skifer.core.rule_policy import analyze_rule_file, analyze_rule_source
from skifer.core.rule_policy import verdict_for_callable


def _analyze(source: str, *, project_root: Path | None = None):
    return analyze_rule_source(
        textwrap.dedent(source),
        filename=str((project_root or Path(".")).joinpath("rules.py")),
        project_root=project_root,
    )


def test_imported_helper_with_alias(tmp_path):
    helper = tmp_path / "project_helpers.py"
    helper.write_text(
        "from pyspark.sql import functions as F\n"
        "def apply(col):\n"
        "    return F.expr('hidden')\n",
        encoding="utf-8",
    )
    source = """
        import project_helpers as h
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def bad_risky(df):
            return {"result": h.apply(df["amount"])}
    """
    verdict = _analyze(source, project_root=tmp_path)[0]
    assert verdict.verdict == "rule.raw_sql"
    assert "via project helper" in verdict.cause

    helper.write_text(
        "from pyspark.sql import functions as F\n"
        "def apply(col):\n"
        "    return F.when(col < 0, F.lit(1)).otherwise(F.lit(0))\n",
        encoding="utf-8",
    )
    assert _analyze(source, project_root=tmp_path)[0].verdict == "compliant"


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ('return df.filter(F.col("amount") < 0)', "compliant"),
        ('return df.filter("amount < 0")', "rule.raw_sql"),
        ('return df.where(f"amount < {x}")', "rule.raw_sql"),
        ("return df.filter(cond)", "rule.unverifiable"),
    ],
)
def test_filter_column_vs_text(body, expected):
    source = f"""
        from pyspark.sql import functions as F
        from skifer import RuleRegistry
        x = 1

        @RuleRegistry.register_rule(kind="transform")
        def check(df):
            {body}
    """
    assert _analyze(source)[0].verdict == expected


def test_generated_closure_has_explained_verdict():
    source = """
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        def make_rule(column):
            def generated(df):
                return {"value": F.col(column)}
            return generated

        RuleRegistry.register_rule(name="r1")(make_rule("amount"))
    """
    verdict = _analyze(source)[0]
    assert verdict.rule == "r1"
    assert verdict.function == "generated"
    assert verdict.verdict == "compliant"
    assert "generated closure" in verdict.cause

    third_party = """
        from vendor_rules import make_bad_rule
        from skifer import RuleRegistry
        RuleRegistry.register_rule(name="r2")(make_bad_rule("amount"))
    """
    verdict = _analyze(third_party)[0]
    assert verdict.verdict == "rule.unverifiable"
    assert "no inspectable source" in verdict.cause


def test_invalid_registration_without_source_is_unverifiable():
    verdict = _analyze(
        """
        from skifer import RuleRegistry
        RuleRegistry.register_rule(name="builtin")(len)
        """
    )[0]
    assert verdict.verdict == "rule.unverifiable"
    assert "no inspectable source" in verdict.cause


@pytest.mark.parametrize(
    "call",
    [
        "F.expr('x')",
        "fn.expr('x')",
        "pyspark.sql.functions.expr('x')",
        "e('x')",
        "df.selectExpr('x')",
        "spark.sql('x')",
        "backend.sql('x')",
        "session.sql('x')",
        "df.filter('x')",
        "df.where(f'{value}')",
    ],
)
def test_every_raw_sql_gate(call):
    source = f"""
        import pyspark
        from pyspark.sql import functions as F
        from pyspark.sql import functions as fn
        from pyspark.sql.functions import expr as e
        from skifer import RuleRegistry

        @RuleRegistry.register_rule(kind="transform")
        def raw(df, spark, backend, session, value):
            return {call}
    """
    assert _analyze(source)[0].verdict == "rule.raw_sql"


def test_stdlib_and_pyspark_calls_are_inspectable_but_third_party_is_not():
    compliant = """
        import math
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def ok(df):
            return {"value": F.lit(math.floor(1.2))}
    """
    assert _analyze(compliant)[0].verdict == "compliant"

    unknown = """
        import vendor_package as vendor
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def bad_unknown(df):
            return {"value": vendor.calculate(df["amount"])}
    """
    verdict = _analyze(unknown)[0]
    assert verdict.verdict == "rule.unverifiable"
    assert "third-party call" in verdict.cause


@pytest.mark.parametrize("dynamic", ["eval(code)", "exec(code)", "__import__(name)", "getattr(df, name)()"])
def test_invalid_dynamic_code_is_unverifiable(dynamic):
    source = f"""
        from skifer import RuleRegistry
        @RuleRegistry.register_rule()
        def dynamic(df, code, name):
            return {dynamic}
    """
    assert _analyze(source)[0].verdict == "rule.unverifiable"


def test_direct_alias_decorator_loader_lambda_and_embedded_fixture():
    source = '''from skifer.core.registry import register_rule as rule
from skifer import RuleRegistry

@rule
def direct(df):
    return {"x": df["x"]}

@RuleRegistry.register_loader(name="load")
def loader(params):
    return params

RuleRegistry.register_rule(name="lambda_rule")(lambda df: {"x": df["x"]})

FIXTURE = """
from skifer import RuleRegistry
@RuleRegistry.register_rule()
def raw_sql_embedded(df):
    return df.where("x > 0")
"""
'''
    verdicts = _analyze(source)
    assert {verdict.rule for verdict in verdicts} == {
        "direct",
        "load",
        "lambda_rule",
        "raw_sql_embedded",
    }
    assert next(item for item in verdicts if item.rule == "load").kind == "loader"
    assert next(
        item for item in verdicts if item.rule == "raw_sql_embedded"
    ).verdict == "rule.raw_sql"


def test_resolution_cycle_and_depth_are_unverifiable():
    cycle = """
        from skifer import RuleRegistry
        def a(df):
            return b(df)
        def b(df):
            return a(df)
        @RuleRegistry.register_rule()
        def invalid_cycle(df):
            return a(df)
    """
    assert "cycle" in _analyze(cycle)[0].cause

    helpers = "\n".join(
        f"def h{i}(df):\n    return h{i + 1}(df)" for i in range(10)
    )
    depth = (
        "from skifer import RuleRegistry\n"
        f"{helpers}\n"
        "def h10(df):\n"
        "    return df\n"
        "@RuleRegistry.register_rule()\n"
        "def invalid_depth(df):\n"
        "    return h0(df)\n"
    )
    assert "depth exceeds 8" in _analyze(depth)[0].cause


def test_rule_policy_never_imports_project(tmp_path):
    policy_source = Path("src/skifer/core/rule_policy.py").read_text(encoding="utf-8")
    assert "importlib" not in policy_source
    assert "exec(" not in policy_source
    assert "__import__" not in policy_source

    dangerous = tmp_path / "dangerous_rules.py"
    dangerous.write_text(
        "raise RuntimeError('must never run')\n"
        "from skifer import RuleRegistry\n"
        "@RuleRegistry.register_rule()\n"
        "def safe(df):\n"
        "    return {'x': df['x']}\n",
        encoding="utf-8",
    )
    verdict = analyze_rule_file(dangerous, project_root=tmp_path)[0]
    assert verdict.verdict == "compliant"


def test_measurement_script_separates_intentionally_invalid_cases(tmp_path):
    (tmp_path / "safe_rules.py").write_text(
        "from skifer import RuleRegistry\n"
        "@RuleRegistry.register_rule()\n"
        "def safe(df):\n"
        "    return {'x': df['x']}\n",
        encoding="utf-8",
    )
    (tmp_path / "bad_rules.py").write_text(
        "from skifer import RuleRegistry\n"
        "@RuleRegistry.register_rule()\n"
        "def raw_sql_bad(df):\n"
        "    return df.where('x > 0')\n",
        encoding="utf-8",
    )
    result = subprocess.run(
        [
            sys.executable,
            "scripts/measure_rule_policy.py",
            str(tmp_path),
            "--label",
            "fixture",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "denominator: 2 registered rules/loaders" in result.stdout
    assert "legitimate: total=1, compliant=1" in result.stdout
    assert "intentionally invalid: total=1, compliant=0, rule.raw_sql=1" in result.stdout


@pytest.mark.parametrize(
    ("rule", "expected"),
    [
        ("via_const", "rule.raw_sql"),
        ("via_getattr", "rule.raw_sql"),
        ("via_module_attr", "rule.raw_sql"),
        ("via_session", "rule.raw_sql"),
        ("via_alias_registry", "rule.raw_sql"),
        ("via_select_expr_kw", "rule.raw_sql"),
        ("via_when_string", "rule.raw_sql"),
        ("via_dict_dispatch", "rule.raw_sql"),
        ("via_df_method_string", "rule.raw_sql"),
        ("clean", "compliant"),
    ],
)
def test_redev_probe_verdicts(rule, expected):
    fixture = Path("tests/fixtures/rule_policy_invalid_probe_rules.py")
    verdicts = {
        verdict.rule: verdict
        for verdict in analyze_rule_file(fixture, project_root=Path.cwd())
    }
    assert verdicts[rule].verdict == expected


def test_dynamic_getattr_is_unverifiable():
    verdict = _analyze(
        """
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def dynamic(df, name_var):
            return {"x": getattr(F, name_var)("1")}
        """
    )[0]
    assert verdict.verdict == "rule.unverifiable"
    assert "dynamic attribute access" in verdict.cause


def test_partial_expr_reference_is_raw_sql():
    verdict = _analyze(
        """
        import functools
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def partial_expr(df):
            operation = functools.partial(F.expr, "1")
            return {"x": operation()}
        """
    )[0]
    assert verdict.verdict == "rule.raw_sql"


def test_long_method_chain_with_column_predicate_is_compliant():
    verdict = _analyze(
        """
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        @RuleRegistry.register_rule(kind="transform")
        def chained(df):
            return df.withColumn("x", F.col("a")).filter(
                F.col("a") > 0
            ).where(F.col("b") == 1)
        """
    )[0]
    assert verdict.verdict == "compliant"


@pytest.mark.parametrize(
    "access",
    [
        'operator.attrgetter("expr")(F)',
        'vars(F)["expr"]',
        'F.__dict__["expr"]',
    ],
)
def test_indirect_attribute_access_is_unverifiable(access):
    verdict = _analyze(
        f"""
        import operator
        from pyspark.sql import functions as F
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def indirect(df):
            return {{"x": {access}}}
        """
    )[0]
    assert verdict.verdict == "rule.unverifiable"
    assert "dynamic attribute access" in verdict.cause


@pytest.mark.parametrize("target", ['ops["f"]("1")', "make()('1')"])
def test_unresolved_callable_result_is_unverifiable(target):
    verdict = _analyze(
        f"""
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def unresolved(df, make):
            ops = {{}}
            return {{"x": {target}}}
        """
    )[0]
    assert verdict.verdict == "rule.unverifiable"


@pytest.mark.parametrize("reference", ["df.selectExpr", "df.sparkSession.sql"])
def test_sql_callable_reference_is_raw_sql(reference):
    verdict = _analyze(
        f"""
        from skifer import RuleRegistry

        @RuleRegistry.register_rule()
        def reference(df):
            operation = {reference}
            return operation
        """
    )[0]
    assert verdict.verdict == "rule.raw_sql"


def test_runtime_and_lint_share_rule_verdict():
    from skifer.core.registry import RuleRegistry

    fixture = Path("tests/fixtures/rule_policy_invalid_probe_rules.py")
    RuleRegistry.clear()
    try:
        runpy.run_path(str(fixture))
        lint_verdicts = analyze_rule_file(fixture, project_root=Path.cwd())
        for lint_verdict in lint_verdicts:
            runtime_verdict = verdict_for_callable(
                RuleRegistry.get_rule(lint_verdict.rule).func,
                rule_name=lint_verdict.rule,
                project_root=Path.cwd(),
            )
            assert runtime_verdict == lint_verdict
    finally:
        RuleRegistry.clear()


def test_callable_absent_from_analyzed_file_is_unverifiable():
    def unregistered_rule(df):
        return df

    verdict = verdict_for_callable(unregistered_rule, rule_name="missing_registration")

    assert verdict.verdict == "rule.unverifiable"
    assert "absent from the analyzed source file" in verdict.cause
