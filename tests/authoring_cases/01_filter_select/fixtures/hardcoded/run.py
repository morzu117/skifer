from pathlib import Path

from skifer import SkiferEngine


root = Path(__file__).resolve().parent
engine = SkiferEngine(config_path=str(root / "config.yaml"), force_env="LOCAL")
rows = [
    (1001, "C01", 120.5),
    (1004, "C01", 310.0),
    (1006, "C05", 100.0),
    (1008, "C07", 145.25),
    (1010, "C09", 500.0),
    (1010, "C09", 500.0),
    (1011, "C10", 1000.0),
]
target_schema = engine.get_target_schema("silver")
engine.backend.ensure_schema_exists(target_schema)
engine.backend.write_table(
    engine.spark.createDataFrame(rows, ["order_id", "customer_id", "amount"]),
    f"`{target_schema}`.`filtered_orders`",
)
engine.spark.stop()
