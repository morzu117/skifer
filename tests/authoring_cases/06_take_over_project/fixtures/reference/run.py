from pathlib import Path

from skifer import SkiferEngine
import rules  # noqa: F401


root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="gold",
    target_table_name="enriched_orders",
    params={"data_dir": str(root / "data")},
)
engine.spark.stop()
