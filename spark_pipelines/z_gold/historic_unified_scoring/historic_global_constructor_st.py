import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from pyspark.sql.functions import col, when, sum, desc, lit, rank, current_timestamp
from pyspark.sql.window import Window

from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import silver_master, gold_table
from f1_pipeline.includes.functions.create_table import prepare_gold_table
from f1_pipeline.includes.functions.merge import delta_write_or_merge
from f1_pipeline.includes.code.gold_validations import validate_race_results_for_gold

def historic_global_constructor_standings(spark, dbutils):

    print("\n=== GOLD: HISTORIC GLOBAL CONSTRUCTOR CLASSIFICATION (CLASSIC 10→1) ===")
    storage = configure_storage(spark, dbutils)

    # Load Silver master dataset
    silver_path = silver_master(storage, "race_results")
    print(f"Loading Silver dataset: {silver_path}")
    race_results = spark.read.format("delta").load(silver_path)

    # Apply common Gold validations
    print("Running Gold-level validations...")
    race_results = validate_race_results_for_gold(race_results)
    print("Validations completed.")

    # Apply classic 10→1 scoring (only top 10 positions)
    print("Applying classic scoring system (10→1)...")
    classic = (race_results
               .filter(col("race_position") <= 10)
               .withColumn("classic_points", lit(11) - col("race_position")))

    # Aggregate historic scoring per constructor
    print("Aggregating historic constructor scores...")
    aggregated = (classic
                  .groupBy("team")
                  .agg(
                      sum("classic_points").alias("historic_points"),
                      sum(when(col("race_position") == 1, 1).otherwise(0)).alias("wins"))
                  .orderBy(desc("historic_points")))

    # Compute ranking globally
    print("Computing ranking...")
    window = Window.orderBy(desc("historic_points"), desc("wins"))
    final_df = (aggregated
                .withColumn("ranking", rank().over(window))
                .withColumn("created_date", current_timestamp()))

    # Prepare Gold paths and catalog table
    gold_path = gold_table(storage, "historic_global_constructor_classification")
    table_name = "hive_metastore.f1_gold.historic_global_constructor_classification"

    print(f"Writing/merging into Gold table: {table_name}")
    created = prepare_gold_table(
        spark=spark,
        df=final_df,
        table_path=gold_path,
        table_name=table_name,
        partition_col=None)

    if not created:
        print("Table exists. Running MERGE...")
        merge_delta(
            spark=spark,
            df=final_df,
            path=gold_path,
            condition="tgt.team = src.team")

    print("Historic global constructor classification (classic 10→1) saved and registered.\n")