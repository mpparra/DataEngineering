from pyspark.sql.functions import col, current_timestamp, lit, current_date
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import CONSTRUCTORS_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_constructors(spark, file_date: str, dbutils):
    file='constructors'
    print("START: constructors Bronze Processing (STATIC DATASET)")
    storage = configure_storage(spark, dbutils)
    read_path = bronze_raw(storage, 'constructors', file_date)

    raw = spark.read.schema(CONSTRUCTORS_SCHEMA).json(read_path)
    print(f"Rows read: {raw.count()}")

    # VALIDATIONS (STATIC)
    if raw.count() == 0:
        raise ValueError(f"constructors.json is empty for file_date={file_date}")

    if raw.filter(col("constructorId").isNull()).count() > 0:
        raise ValueError("constructorId cannot be NULL in static dataset.")

    dupes = (
        raw.groupBy("constructorId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate constructorId values detected.")
    print("=== VALIDATION PASSED ===")

    # TRANSFORMATION
    df = (
        raw.drop("url")
           .withColumnRenamed("constructorId", "constructor_id")
           .withColumnRenamed("constructorRef", "constructor_ref")
           .withColumnRenamed("name", "team")
           .withColumn("file_date", lit(file_date))
           .withColumn("ingest_date", current_date())
           .withColumn("ingest_ts", current_timestamp()))

    # WRITE (STATIC → OVERWRITE)
    print(f"Writing to Delta")
    write_path=bronze_processed(storage, 'constructors', file_date)
    df.write.format("delta").mode('append').save(write_path)

    print("=== DONE: constructors Bronze Processing ===")
