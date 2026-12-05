"""A first Bronze -> Silver pipeline, run locally with no cluster.

    python examples/01_first_pipeline/run.py
"""

from pathlib import Path

from skifer import SkiferEngine, setup_notebook

REPO_ROOT = setup_notebook()
EXAMPLE_DIR = Path(REPO_ROOT) / "examples" / "01_first_pipeline"
YAML_PATH = EXAMPLE_DIR / "silver_orders.yaml"

engine = SkiferEngine(force_env="LOCAL")
run_id = engine.run_from_yaml(
    str(YAML_PATH),
    target_layer="silver",
    target_table_name="orders",
    params={"example_dir": EXAMPLE_DIR.as_posix()},
)
print(f"Run ID: {run_id}")

# Interactively the table lands in your sandbox schema (silver_<user>), not in `silver`.
engine.spark.table(
    f"{engine.get_target_schema('silver')}.orders"
).orderBy("order_id").show(truncate=False)
