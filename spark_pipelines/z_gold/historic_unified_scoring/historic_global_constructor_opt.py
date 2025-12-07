import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs import configure_storage
from f1_pipeline.includes.configs import gold_table
from f1_pipeline.includes.functions import optimize_table

def optimize_hg_constructor_st(spark, dbutils):

    print("\n=== OPTIMIZE: HISTORIC GLOBAL CONSTRUCTOR CLASSIFICATION ===")
    storage = configure_storage(spark, dbutils)

    gold_path = gold_table(storage, "historic_global_constructor_classification")
    print(f"Optimizing Gold table at: {gold_path}")

    optimize_table(
        spark=spark,
        table_path=gold_path,
        zorder_cols=["historic_points", "ranking"])

    print("Optimize completed: constructor historic classification.\n")

