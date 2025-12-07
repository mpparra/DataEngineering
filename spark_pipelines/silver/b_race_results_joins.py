import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from pyspark.sql.functions import col, current_timestamp, lit, when
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import silver_temp_joined, silver_temp_valid

def join_race_results(spark, file_date, dbutils):
    print("=== SILVER: race_results JOINS ===")
    storage = configure_storage(spark, dbutils)

    #LOADS
    results_df      = spark.read.format("delta")\
                                .load(silver_temp_valid(storage, 'results', file_date))
    drivers_df      = spark.read.format("delta")\
                                .load(silver_temp_valid(storage, 'drivers', file_date))
    constructors_df = spark.read.format("delta")\
                                .load(silver_temp_valid(storage, 'constructors', file_date))
    races_df        = spark.read.format("delta")\
                                .load(silver_temp_valid(storage, 'races', file_date))
    circuits_df     = spark.read.format("delta")\
                                .load(silver_temp_valid(storage, 'circuits', file_date))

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

    # Check for nulls in critical columns
    critical_cols = ["race_year", "race_id", "driver_id", "constructor_id", "points"]
    null_issues = [c for c in critical_cols if 
                   joined_df.filter(col(c).isNull()).count() > 0]
    if null_issues:
        raise ValueError(f"Nulls detected after join in columns: {null_issues}")
    
    write_path=silver_temp_joined(storage, 'race_results', file_date)
    
    joined_df.write.format("delta").mode('overwrite').save(write_path)
    
    print(f"Joined race-results written to {write_path}")