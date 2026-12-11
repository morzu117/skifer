"""Execute the installed starter over the same orders CSV on both connectors."""

import os
from pathlib import Path
import subprocess
import sys
import sysconfig
from tempfile import TemporaryDirectory

from skifer import load_schema, open_project
from skifer.core import pipeline
from skifer.core.ir import parse_to_ir
from skifer.core.spark_backend import SparkBackend
from skifer.core.spark_connector import SparkConnector
from skifer.spark_factory import get_spark_session
from skifer_duckdb import DuckDBConnector


def preview(path, source, connector):
    parsed = parse_to_ir(load_schema(str(path), params={"orders_source": source}))
    check = pipeline.preflight(parsed, connector, action="execute")
    assert check.ok and not check.conditions, check.to_dict()
    result = pipeline.execute(parsed, connector)
    return connector.fetch_rows(result.dataframe, 20)


with TemporaryDirectory(prefix="skifer-kit-") as directory:
    root = Path(directory)
    cli = Path(sysconfig.get_path("scripts")) / "skifer"
    subprocess.run([cli, "init"], cwd=root, check=True)
    subprocess.run([sys.executable, "starter_duckdb.py"], cwd=root, check=True)
    silver = root / "schemas/silver/orders.yaml"
    with DuckDBConnector(root / ".skifer/silver.duckdb") as duck:
        print("DuckDB:", preview(silver, "main.orders_input", duck))

    os.chdir(root)
    spark, _ = get_spark_session(warehouse_dir=str(root / "warehouse"))
    try:
        with open_project(root, provider="spark") as project:
            bronze = project.run_from_yaml(
                "schemas/bronze/orders.yaml", target_layer="bronze",
                params={"orders_file": str(root / "starter_data/orders.csv")},
            )
        connector = SparkConnector(SparkBackend(spark, is_local=True))
        print("Spark:", preview(silver, bronze.target_fqn, connector))
    finally:
        spark.stop()
