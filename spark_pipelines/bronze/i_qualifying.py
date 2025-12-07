from pyspark.sql.functions import current_timestamp, lit, current_date, col
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import QUALIFYING_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_qualifying(spark, file_date: str,dbutils):

    print("=== START: qualifying Bronze Processing ===")
    storage = configure_storage(spark, dbutils)

    raw_path_full = bronze_raw(storage, 'qualifying',file_date)
    raw = (
        spark.read
        .option("multiline", "true")
        .schema(QUALIFYING_SCHEMA)
        .json(raw_path_full))
    print(f"Rows read: {raw.count()}")

    # VALIDATIONS
    # Empty file
    if raw.count() == 0:
        raise ValueError(f"qualifying.json is empty for file_date={file_date}")

    # Mandatory keys
    invalid_keys = raw.filter(col("raceId").isNull() | col("driverId").isNull())
    if invalid_keys.count() > 0:
        raise ValueError("raceId or driverId cannot be NULL.")

    # position >= 1 (qualifying position)
    invalid_position = raw.filter(col("position") < 1)
    if invalid_position.count() > 0:
        raise ValueError("Invalid qualifying position: must be >= 1.")

    # Duplicates at natural key level: (raceId, driverId)
    dupes = (
        raw.groupBy("raceId", "driverId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate (raceId, driverId) combinations found.")

    print("=== VALIDATION PASSED ===")

    # TRANSFORMATION
    df = (
        raw.withColumnRenamed("raceId", "race_id")
           .withColumnRenamed("driverId", "driver_id")
           .withColumnRenamed("qualifyId", "qualify_id")
           .withColumnRenamed("constructorId", "constructor_id")
           .withColumn("file_date", lit(file_date))
           .withColumn("ingest_date", current_date())
           .withColumn("ingest_ts", current_timestamp()))
    
    # WRITE TO DELTA

    print(f"Writing to Delta table")

    write_path=bronze_processed(storage, 'qualifying', file_date)
    df.write.format("delta").mode('append').save(write_path)

    print("DONE: qualifying Bronze Processing")