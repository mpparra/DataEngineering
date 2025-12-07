import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from pyspark.sql.functions import col
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.configs.config_paths import bronze_processed, silver_temp_valid

def validate_race_results(spark, file_date: str, dbutils):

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

    # Referential integrity
    if results_df.join(drivers_df, "driver_id", "left_anti").count() > 0:
        raise ValueError("Missing driver_id in drivers.")

    if results_df.join(races_df, "race_id", "left_anti").count() > 0:
        raise ValueError("Missing race_id in races.")

    if results_df.join(constructors_df, "constructor_id", "left_anti").count() > 0:
        raise ValueError("Missing constructor_id in constructors.")

    # Business rules
    if results_df.filter(col("position") <= 0).count() > 0:
        raise ValueError("position <= 0 detected.")

    if results_df.filter(col("points") < 0).count() > 0:
        raise ValueError("Negative points detected.")
    
    if results_df.filter(col("points") > 50).count() > 0:
        raise ValueError("Points out of expected range.")

    # Logical duplicates
    if results_df.groupBy("result_id").count().filter("count > 1").count() > 0:
        raise ValueError("Duplicated result_id detected.")

    # Robust duplicate validation: only exact repeated participations
    dupes_multiple_fields = (results_df.groupBy("race_id","driver_id","constructor_id",
                                                "grid","position")
                                        .count().filter("count > 1"))
    if dupes_multiple_fields.count() > 0:
        raise ValueError("(race_id, driver_id) duplicated. Invalid dataset.")



    # Winner & points consistency
    missing_winner = (results_df.groupBy("race_id").agg({"position": "min"})
                      .filter("min(position) <> 1"))
    if missing_winner.count() > 0:
        raise ValueError("Some races do not contain a winner (position=1 missing).")

    invalid_point_logic = results_df.filter(
        (col("position") > 10) & (col("points") > 1))
    if invalid_point_logic.count() > 0:
        raise ValueError("Points inconsistent with race position.")

    print("=== VALIDATIONS PASSED >>>> WRITING ===")

    results_df.write.format("delta").mode('overwrite')\
                    .save(silver_temp_valid(storage, 'results', file_date))

    drivers_df.write.format("delta").mode('overwrite')\
                                    .save(silver_temp_valid(storage, 'drivers', file_date))

    constructors_df.write.format("delta").mode('overwrite')\
                                         .save(silver_temp_valid(storage, 'constructors', file_date))

    races_df.write.format("delta").mode('overwrite')\
                                  .save(silver_temp_valid(storage, 'races', file_date))

    circuits_df.write.format("delta").mode('overwrite')\
                                     .save(silver_temp_valid(storage, 'circuits', file_date))

    print(f"Validated results written")
