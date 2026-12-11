from pathlib import Path

from pyspark.sql import functions as F

from skifer import SkiferEngine
import rules  # noqa: F401


root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="silver",
    target_table_name="checked_orders",
    params={"data_dir": str(root / "data")},
)
target = f"{engine.get_target_schema('silver')}.checked_orders"
negative_count = engine.spark.table(target).filter(F.col("amount") < 0).count()
print(f"negative_amounts={negative_count}")
engine.spark.stop()
