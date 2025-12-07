import sys
sys.path.append("/Workspace/Users/495mpp@gmail.com/f1_project_pf")
from f1_pipeline.includes.configs.storage import configure_storage
from f1_pipeline.includes.functions.merge import delta_write_or_merge
from f1_pipeline.includes.configs.config_paths import silver_temp_joined, silver_master

def merge_race_results(spark, file_date: str, dbutils):
    print("=== SILVER: race_results MERGE / WRITE ===")
    
    storage = configure_storage(spark, dbutils)

    reading_path=silver_temp_joined(storage, 'race_results', file_date)

    joined_df = spark.read.format("delta").load(reading_path)

    write_path = silver_master(storage, 'race_results')

    merge_condition = """
        tgt.race_id = src.race_id AND
        tgt.driver_id = src.driver_id AND
        tgt.team = src.team AND
        tgt.grid = src.grid AND
        tgt.race_position = src.race_position
    """


    delta_write_or_merge(spark, joined_df, write_path, merge_condition, 'silver', partition_col='race_year')

    print("=== DONE: race_results Silver MERGE ===")
