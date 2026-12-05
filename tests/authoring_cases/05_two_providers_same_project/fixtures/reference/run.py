import os
from pathlib import Path

from skifer import SkiferEngine


provider = os.environ["SKIFER_PROVIDER"]
if provider not in {"local_a", "local_b"}:
    raise SystemExit("Unsupported provider selection.")
root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
engine.run_from_yaml(
    str(root / "pipeline.yaml"),
    target_layer="gold",
    target_table_name="provider_orders",
    params={"data_dir": str(root / "data"), "provider": provider},
)
engine.spark.stop()
