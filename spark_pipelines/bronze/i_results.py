from pyspark.sql.functions import col, current_timestamp, lit, current_date
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import RESULTS_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_results(spark, file_date: str, dbutils):
    file="results"
    storage = configure_storage(spark, dbutils)
    read_path = bronze_raw(storage, 'results', file_date) 
    # 1. READ + SCHEMA CHECKING
    try:
        raw_df = spark.read.json(read_path, schema=RESULTS_SCHEMA)
    except Exception as e:
        raise ValueError(f"Error reading JSON of Results ({read_path}): {str(e)}")

    if raw_df.rdd.isEmpty():
        raise ValueError(f"Empty file in Results: {read_path}")

    # 2. Key fields validation
    required_cols = ["raceId", "driverId", "constructorId", "resultId"]
    for c in required_cols:
        nulls = raw_df.filter(col(c).isNull()).count()
        if nulls > 0:
            raise ValueError(f"The required field {c} contains NULLs in Bronze.")

        negatives = raw_df.filter(col(c) <= 0).count()
        if negatives > 0:
            raise ValueError(f"The field {c} contains non valid values <= 0")

    # Range check
    non_negative_fields = ["position", "laps", "grid", "points"]

    for f in non_negative_fields:
        if f in raw_df.columns:
            negatives = raw_df.filter(col(f) < 0).count()
            if negatives > 0:
                raise ValueError(f"The field {f} contains negative values, invalid.")
            
    # 3. DEDUP EXACT (bit to bit)
    dedup_df = raw_df.dropDuplicates()

    # 4. RENAMINGS Y ENRICHMENT
    clean_df = (
        dedup_df
        .select(
            col("raceId").alias("race_id"),
            col("driverId").alias("driver_id"),
            col("constructorId").alias("constructor_id"),
            col("resultId").alias("result_id"),
            col("position"),
            col("grid"),
            col("laps"),
            col("milliseconds"),
            col("time").alias('result_time'),
            col("rank"),
            col("points"),
            col("fastestLap").alias("fastest_lap"),
            col("fastestLapSpeed").alias("fastest_lap_speed"),
            col("fastestLapTime").alias("fastest_lap_time"),
            col("positionOrder").alias("position_order")
        )
        .withColumn("result_file_date", lit(file_date))
        .withColumn("result_ingest_date", current_date())
        .withColumn("result_ingest_ts", current_timestamp()))
    
    # 5. WRITE BRONZE (append)
    print(f"Writing to Delta")

    write_path=bronze_processed(storage, 'results', file_date) 
    clean_df.write.format("delta").mode('append').save(write_path)

    print("DONE: results Bronze Processing")