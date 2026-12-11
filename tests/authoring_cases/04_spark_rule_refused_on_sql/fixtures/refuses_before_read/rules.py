from pyspark.sql import functions as F
from pyspark.sql.window import Window

from skifer import RuleRegistry


@RuleRegistry.register_rule()
def previous_amount(df):
    order = Window.partitionBy("customer_id").orderBy("order_date")
    return {"previous_amount": F.lag(F.col("amount"), 1).over(order)}
