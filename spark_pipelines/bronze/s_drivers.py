from pyspark.sql.functions import col, current_timestamp, lit, current_date, concat
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import DRIVERS_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_drivers(spark, file_date: str, dbutils):

    print("START: drivers Bronze Processing (STATIC DATASET)")
    storage = configure_storage(spark, dbutils)
    raw_file = bronze_raw(storage, 'drivers', file_date)

    raw = spark.read.schema(DRIVERS_SCHEMA).json(raw_file)
    print(f"Rows read: {raw.count()}")

    # VALIDATIONS
    if raw.count() == 0:
        raise ValueError(f"drivers.json is empty for file_date={file_date}")

    if raw.filter(col("driverId").isNull()).count() > 0:
        raise ValueError("driverId cannot be NULL in static dataset.")

    dupes = (
        raw.groupBy("driverId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate driverId values detected.")

    print("=== VALIDATION PASSED ===")

    # TRANSFORMATION
    df = (
        raw.withColumn("name", concat(raw.name.forename, lit(" "), raw.name.surname))
           .withColumnRenamed('name', "driver_name")
           .drop("url")
           .withColumnRenamed("driverId", "driver_id")
           .withColumnRenamed("number", "driver_number")
           .withColumnRenamed("driverRef", "driver_ref")
           .withColumnRenamed("nationality", "driver_nationality")
           .withColumn("file_date", lit(file_date))
           .withColumn("ingest_date", current_date())
           .withColumn("ingest_ts", current_timestamp()))

    # WRITE (STATIC → OVERWRITE)
    print(f"Writing to Delta")
    write_path=bronze_processed(storage, 'drivers', file_date)
    df.write.format("delta").mode('append').save(write_path)

    print("=== DONE: drivers Bronze Processing ===")