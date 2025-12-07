from pyspark.sql.functions import current_timestamp, lit, current_date, col
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.schemas import CIRCUITS_SCHEMA
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_circuits(spark, file_date: str, dbutils):

    print("=== START: circuits Bronze Processing (STATIC DATASET) ===")
    file="circuits"
    storage = configure_storage(spark, dbutils)
    raw_path_full = bronze_raw(storage, 'circuits', file_date)

    raw = (
        spark.read
        .schema(CIRCUITS_SCHEMA)
        .option("header", True)
        .csv(raw_path_full))

    print(f"Rows read: {raw.count()}")

    # VALIDATIONS (STATIC)
    if raw.count() == 0:
        raise ValueError(f"circuits.csv is empty for file_date={file_date}")

    if raw.filter(col("circuitId").isNull()).count() > 0:
        raise ValueError("circuitId cannot be NULL in a static dataset.")

    # duplicates on natural key
    dupes = (
        raw.groupBy("circuitId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate circuitId values detected in circuits.csv")

    print("VALIDATION PASSED")

    # TRANSFORMATION
    df = (
        raw.select(
            "circuitId", "circuitRef", "name", "location",
            "country", "lat", "lng", "alt"
        )
        .withColumnRenamed("circuitId", "circuit_id")
        .withColumnRenamed("circuitRef", "circuit_ref")
        .withColumnRenamed("lat", "latitude")
        .withColumnRenamed("lng", "longitude")
        .withColumnRenamed("alt", "altitude")
        .withColumn("file_date", lit(file_date))
        .withColumn("ingest_date", current_date())
        .withColumn("ingest_ts", current_timestamp()))

    # WRITE (STATIC → OVERWRITE)
    print(f"Writing to Delta")
    write_path=bronze_processed(storage, 'circuits', file_date) 
    df.write.format("delta").mode('append').save(write_path)

    print("DONE: circuits Bronze Processing")
