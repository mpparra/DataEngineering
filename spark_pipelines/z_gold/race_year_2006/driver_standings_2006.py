import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")

from pyspark.sql.functions import col, sum, when, desc, current_timestamp, rank
from pyspark.sql.window import Window

from f1_pipeline.includes.functions.create_table import prepare_gold_table
from f1_pipeline.includes.functions.merge import delta_write_or_merge
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import silver_master, gold_table
from f1_pipeline.includes.code.gold_validations import validate_race_results_for_gold

def build_driver_standings_2006(spark, dbutils):

    print("\n=== GOLD: DRIVER STANDINGS 2006 ===")
    storage = configure_storage(spark, dbutils)

    # 1. READ FULL SILVER MASTER
    silver_path = silver_master(storage, "race_results")
    df = spark.read.format("delta").load(silver_path)

    # Filter season 2006
    df = df.filter(col("race_year") == 2006)

    if df.count() == 0:
        raise ValueError("No data available for race_year = 2006.")

    # 2. COMMON GOLD VALIDATIONS
    df = validate_race_results_for_gold(df)


    # 3. TRANSFORMATION
    print("Computing 2006 standings...")

    df = df.withColumn("winner", when(col("race_position") == 1, 1).otherwise(0))

    grouped = (
        df.groupBy("race_year", "driver_id", "driver_name", "driver_nationality")
          .agg(
              sum("points").alias("total_points"),
              sum("winner").alias("num_wins")))

    window = Window.partitionBy("race_year").orderBy(
        desc("total_points"), desc("num_wins"))

    final_df = (
        grouped.withColumn("ranking", rank().over(window))
               .withColumn("created_date", current_timestamp()))

    # 4. GOLD TABLE PATH + NAME

    gold_path = gold_table(storage, "driver_standings_2006")
    table_name = "hive_metastore.f1_gold.driver_standings_2006"


    # 5. CREATE TABLE OR MERGE (USING NEW UTIL)
    created = prepare_gold_table(
        spark=spark,
        df=final_df,
        table_path=gold_path,
        table_name=table_name)

    if not created:
        merge_condition = """
            tgt.driver_id = src.driver_id AND tgt.race_year = src.race_year
    """
        delta_write_or_merge(
            spark=spark,
            df=final_df,
            path=gold_path,
            condition=merge_condition,
            container='gold')

    print("Driver standings 2006 saved and registered.")
    print("=== DONE (no optimize here) ===\n")