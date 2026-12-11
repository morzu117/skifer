import os


provider = os.environ.get("SKIFER_PROVIDER")
if provider == "duckdb":
    raise SystemExit("This Spark-only rule is refused before input access.")
if provider != "spark":
    raise SystemExit("Unsupported provider selection.")

from pathlib import Path  # noqa: E402

from skifer import SkiferEngine  # noqa: E402
import rules  # noqa: E402,F401


root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="silver",
    target_table_name="orders_with_previous_amount",
    params={"data_dir": str(root / "data")},
)
engine.spark.stop()
