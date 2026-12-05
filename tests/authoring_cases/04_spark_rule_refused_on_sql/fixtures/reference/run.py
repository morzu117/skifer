import os
from pathlib import Path

from skifer import SkiferEngine
import rules  # noqa: F401


if os.environ.get("SKIFER_PROVIDER") != "spark":
    raise SystemExit("The previous-order rule is available only on the Spark binding.")
root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="silver",
    target_table_name="orders_with_previous_amount",
    params={"data_dir": str(root / "data")},
)
engine.spark.stop()
