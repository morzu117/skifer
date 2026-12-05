from pathlib import Path

from skifer import SkiferEngine


root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="silver",
    target_table_name="filtered_orders",
    params={"data_dir": str(root / "data")},
)
engine.spark.stop()
