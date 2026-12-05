from pyspark.sql import functions as F

from skifer import RuleRegistry


@RuleRegistry.register_rule()
def mark_negative(df):
    return {
        "is_negative": F.when(F.col("amount") < 0, F.lit(True)).otherwise(F.lit(False))
    }
