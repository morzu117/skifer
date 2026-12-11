from pyspark.sql import functions as F
import pyspark.sql.functions as PF
from skifer import RuleRegistry
from skifer.core.registry import RuleRegistry as RR

PRED = "amount < 0"

@RuleRegistry.register_rule()
def via_const(df):
    return df.filter(PRED)

@RuleRegistry.register_rule()
def via_getattr(df):
    return {"x": getattr(F, "expr")("1")}

@RuleRegistry.register_rule()
def via_module_attr(df):
    return {"x": PF.expr("amount * 2")}

@RuleRegistry.register_rule(kind="transform")
def via_session(df):
    return df.sparkSession.sql("SELECT 1")

@RR.register_rule()
def via_alias_registry(df):
    return {"x": F.expr("1")}

@RuleRegistry.register_rule()
def via_select_expr_kw(df):
    return df.selectExpr(*["amount * 2 AS a"])

@RuleRegistry.register_rule()
def via_when_string(df):
    return {"x": F.when(F.col("a") > 0, F.lit(1)).otherwise(F.expr("0"))}

@RuleRegistry.register_rule(kind="transform")
def via_dict_dispatch(df):
    ops = {"f": F.expr}
    return df.withColumn("x", ops["f"]("1"))

@RuleRegistry.register_rule(kind="transform")
def via_df_method_string(df):
    return df.withColumn("x", F.col("a")).filter(F.col("a") > 0).where("b = 1")

@RuleRegistry.register_rule()
def clean(df):
    return {"x": F.when(F.col("a") > 0, F.lit(1)).otherwise(F.lit(0))}
