from f1_pipeline.includes.functions import optimize_table
from f1_pipeline.includes.configs import gold_table
from f1_pipeline.includes.configs import configure_storage

def optimize_constructor_standings_2006(spark, dbutils):
    storage = configure_storage(spark, dbutils)

    gold_path = gold_table(storage, "constructor_standings_2006")

    print(f"Optimizing Gold: {gold_path}")
    optimize_table(
        spark=spark,
        table_path=gold_path,
        zorder_cols=["race_year", "driver_id"]
    )
    print("Optimization (Z-ORDER) completed.")
