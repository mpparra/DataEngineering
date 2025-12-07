import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")

from pyspark.sql.functions import current_timestamp, lit, current_date, col
from f1_pipeline.includes.configs.schemas import LAP_TIMES_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed


def process_lap_times(spark, file_date: str, dbutils):
    """Bronze processing for lap_times.csv."""
    print(f"\n=== BRONZE: Processing lap_times for file_date={file_date} ===")

    storage = configure_storage(spark, dbutils)

    print("Reading raw CSV...")
    raw = spark.read.csv(
        bronze_raw(storage, "lap_times", file_date),
        schema=LAP_TIMES_SCHEMA
    )
    print(f"Rows read: {raw.count()}")

    # --- VALIDATIONS ---
    print("Running Bronze validations...")

    if raw.count() == 0:
        raise ValueError(f"lap_times.csv is empty for {file_date}")

    if raw.filter(col("raceId").isNull() | col("driverId").isNull()).count() > 0:
        raise ValueError("Null raceId or driverId detected.")

    if raw.filter(col("lap").isNull() | (col("lap") < 1)).count() > 0:
        raise ValueError("Invalid lap values (<1 or NULL).")

    if raw.filter(col("position") < 1).count() > 0:
        raise ValueError("Invalid position values (<1).")

    if raw.filter(col("time").isNull()).count() > 0:
        raise ValueError("Null time values detected.")

    dupes = raw.groupBy("raceId", "driverId", "lap").count().filter(col("count") > 1)
    if dupes.count() > 0:
        dupes.show(20, truncate=False)
        raise ValueError("Duplicate rows for (raceId, driverId, lap).")

    print("Validations passed.")

    # --- TRANSFORMATIONS ---
    print("Applying transformations...")
    df = (raw
          .withColumnRenamed("raceId", "race_id")
          .withColumnRenamed("driverId", "driver_id")
          .withColumn("file_date", lit(file_date))
          .withColumn("ingest_date", current_date())
          .withColumn("ingest_ts", current_timestamp()))

    # --- WRITE TO DELTA ---
    write_path = bronze_processed(storage, "lap_times", file_date)
    print(f"Writing to Delta: {write_path}")
    df.write.format("delta").mode("append").save(write_path)

    print("=== DONE: lap_times Bronze Processing ===\n")
