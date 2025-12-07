# Databricks notebook source
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from pyspark.sql.functions import col, when, lit, current_timestamp
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_processed, silver_temp_valid


file_date='2021-03-21'
print("=== SILVER: race_results VALIDATIONS ===")
storage = configure_storage(spark, dbutils)
# Load Bronze results

results_df      = spark.read.format("delta")\
                            .load(bronze_processed(storage, 'results', file_date))
drivers_df      = spark.read.format("delta")\
                            .load(bronze_processed(storage, 'drivers', file_date))
constructors_df = spark.read.format("delta")\
                            .load(bronze_processed(storage, 'constructors', file_date))
races_df        = spark.read.format("delta")\
                            .load(bronze_processed(storage, 'races', file_date))
circuits_df     = spark.read.format("delta")\
                            .load(bronze_processed(storage, 'circuits', file_date))

print(f"Rows read from Bronze: {results_df.count()}")

joined_df = (
    results_df
    .join(drivers_df, "driver_id", "left")
    .join(constructors_df, "constructor_id", "left")
    .join(races_df, "race_id", "left")
    .join(circuits_df, "circuit_id", "left")
)
joined_df = (
    joined_df
    .select(
        "race_year",
        "race_id",
        "race_name",
        "race_date",
        "location",
        "driver_id",
        "driver_name",
        "driver_nationality",
        "team",
        "result_id",
        "grid",
        "fastest_lap",
        "race_time",
        col("position").alias("race_position"),
        "points",
        col("result_ingest_date").alias("bronze_ingest_date"),
        col("result_ingest_ts").alias("bronze_ingest_ts"),
        col("result_file_date").alias("file_date"))
    .withColumn("silver_created_date", current_timestamp())
    .withColumn("silver_updated_date", current_timestamp())
    .withColumn("winner", when(col("race_position") == 1, lit(1)).otherwise(0))
    .dropDuplicates())


# COMMAND ----------

joined_df.groupBy("race_id","driver_id","team", 'race_year', 'grid').count().filter("count > 1").orderBy('race_id').display()

# COMMAND ----------

joined_df.groupBy("race_id","driver_id","team", 'race_year', 'race_position').count().filter("count > 1").orderBy('race_id').display()

# COMMAND ----------

joined_df[joined_df['race_id']==60].display()