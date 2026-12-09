"""Execute the installed starter over the same bronze.orders on both connectors."""

from pathlib import Path
import subprocess
import sys
import sysconfig
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from skifer import load_schema
from skifer.core import pipeline
from skifer.core.ir import parse_to_ir
from skifer.core.spark_backend import SparkBackend
from skifer.core.spark_connector import SparkConnector
from skifer_duckdb import DuckDBConnector


def preview(parsed, connector):
    check = pipeline.preflight(parsed, connector, action="execute")
    assert check.ok and not check.conditions, check.to_dict()
    result = pipeline.execute(parsed, connector)
    return connector.fetch_rows(result.dataframe, 20)


with TemporaryDirectory(prefix="skifer-kit-") as directory:
    root = Path(directory)
    cli = Path(sysconfig.get_path("scripts")) / "skifer"
    subprocess.run([cli, "init"], cwd=root, check=True)
    subprocess.run([sys.executable, "starter_duckdb.py"], cwd=root, check=True)
    parsed = parse_to_ir(load_schema(str(root / "schemas/silver/orders.yaml")))
    with DuckDBConnector(root / ".skifer/starter.duckdb") as duck:
        orders = duck.execute_sql("SELECT order_id, status, amount FROM bronze.orders").fetchall()
        print("DuckDB:", preview(parsed, duck))

    spark = (SparkSession.builder.master("local[2]").appName("Skifer authoring kit")
             .config("spark.sql.warehouse.dir", str(root / "warehouse")).getOrCreate())
    try:
        spark.sql("CREATE SCHEMA bronze")
        spark.createDataFrame(orders, "order_id INT, status STRING, amount INT").write.saveAsTable(
            "bronze.orders"
        )
        print("Spark:", preview(parsed, SparkConnector(SparkBackend(spark, is_local=True))))
    finally:
        spark.stop()
