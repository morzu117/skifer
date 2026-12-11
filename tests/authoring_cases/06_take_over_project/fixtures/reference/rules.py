from pyspark.sql import functions as F

from skifer import RuleRegistry


@RuleRegistry.register_rule()
def enrich_orders(df):
    return {
        "total_with_tax": F.col("amount") * F.lit(1.2),
        "priority_band": F.when(F.col("amount") >= 500, F.lit("priority")).otherwise(
            F.lit("standard")
        ),
    }
