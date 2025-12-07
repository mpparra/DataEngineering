from pyspark.sql.functions import current_timestamp, lit, current_date, col
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import PITSTOPS_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_pit_stops(spark, file_date: str, dbutils):

    print("START: pit_stops Bronze Processing")
    storage = configure_storage(spark, dbutils)

    raw_path_full = bronze_raw(storage, 'pit_stops',file_date) 
    raw = (
        spark.read
        .schema(PITSTOPS_SCHEMA)
        .option("multiline", "true")
        .json(raw_path_full))
    
    print(f"Rows read: {raw.count()}")
    # VALIDATIONS
    # Empty file
    if raw.count() == 0:
        raise ValueError(f"pit_stops.json is empty for file_date={file_date}")

    # Mandatory keys
    invalid_keys = raw.filter(col("raceId").isNull() | col("driverId").isNull())
    if invalid_keys.count() > 0:
        raise ValueError("raceId or driverId cannot be NULL.")

    # stop_number >= 1
    invalid_stop = raw.filter(col("stop") < 1)
    if invalid_stop.count() > 0:
        raise ValueError("Invalid stop values: must be >= 1.")

    # lap >= 1
    invalid_lap = raw.filter(col("lap") < 1)
    if invalid_lap.count() > 0:
        raise ValueError("Invalid lap values: must be >= 1.")

    # Duplicate natural keys: (raceId, driverId, stop)
    dupes = (
        raw.groupBy("raceId", "driverId", "stop")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate (raceId, driverId, stop) combinations found.")

    print("VALIDATION PASSED")

    # TRANSFORMATION
    df = (
        raw.withColumnRenamed("raceId", "race_id")
           .withColumnRenamed("driverId", "driver_id")
           .withColumnRenamed("stop", "stop_number")
           .withColumn("file_date", lit(file_date))
           .withColumn("ingest_date", current_date())
           .withColumn("ingest_ts", current_timestamp()))
    
    # WRITE TO DELTA
    print(f"Writing to Delta table")

    write_path=bronze_processed(storage, 'pit_stops',file_date)
    df.write.format("delta").mode('append').save(write_path)
    
    print("DONE: pit_stops Bronze Processing")