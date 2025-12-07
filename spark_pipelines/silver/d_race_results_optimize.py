import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.functions.optimize import optimize_table
from f1_pipeline.includes.configs.config_paths import silver_master
from f1_pipeline.includes.configs.storage import configure_storage
def optimize_race_results(spark, dbutils):
    print("=== SILVER: race_results OPTIMIZE ===")

    zorder_cols=["race_id", "driver_id"]

    storage=configure_storage(spark, dbutils)

    path=silver_master(storage, 'race_results')

    print("Running ZORDER optimization...")
    optimize_table(spark, path, zorder_cols)

    print("=== DONE: race_results Silver ===")