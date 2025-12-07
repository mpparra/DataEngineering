from pyspark.sql.functions import (col, current_timestamp, to_timestamp, concat,   current_date, lit, when)
import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.schemas import RACES_SCHEMA
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_raw, bronze_processed

def process_races(spark, file_date: str, dbutils):
    file='races'
    print("=== START: races Bronze Processing (STATIC DATASET) ===")
    storage = configure_storage(spark, dbutils)
    raw_file = bronze_raw(storage, 'races', file_date)

    raw = (spark.read
             .schema(RACES_SCHEMA)
             .option("header", True)
             .csv(raw_file))

    # Replace "\N" times (common in this dataset)
    raw = raw.withColumn("time", when(col("time") == "\\N", "12:00:00")\
              .otherwise(col("time")))

    print(f"Rows read: {raw.count()}")

    # VALIDATIONS
    if raw.count() == 0:
        raise ValueError(f"races.csv is empty for file_date={file_date}")

    if raw.filter(col("raceId").isNull() | col("circuitId").isNull()).count() > 0:
        raise ValueError("raceId or circuitId contains NULL values.")

    dupes = (
        raw.groupBy("raceId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate raceId values detected in static dataset.")

    # VALIDATIONS
    if raw.count() == 0:
        raise ValueError(f"races.csv is empty for file_date={file_date}")

    if raw.filter(col("raceId").isNull() | col("circuitId").isNull()).count() > 0:
        raise ValueError("raceId or circuitId contains NULL values.")

    dupes = (
        raw.groupBy("raceId")
           .count()
           .filter(col("count") > 1))
    if dupes.count() > 0:
        raise ValueError("Duplicate raceId values detected in static dataset.")

    print("=== VALIDATION PASSED ===")

    # TRANSFORMATION
    df = (
        raw.withColumn(
                "race_timestamp", to_timestamp(
                    concat(col("date"), lit(" "), col("time")),"yyyy-MM-dd HH:mm:ss"))
            .select(
                col("raceId").alias("race_id"),
                col("year").alias("race_year"),
                col("circuitId").alias("circuit_id"),
                col("name").alias("race_name"),
                col("round").alias('race_round'),
                col("date").alias('race_date'),
                col("time").alias('race_time'),
                "race_timestamp")
            .withColumn("file_date", lit(file_date))
            .withColumn("ingest_date", current_date())
            .withColumn("ingest_ts", current_timestamp()))

    # WRITE
    print(f"Writing to Delta")
    write_path=bronze_processed(storage, 'races', file_date)
    df.write.format("delta").mode('append').save(write_path)

    print("=== DONE: races Bronze Processing ===")