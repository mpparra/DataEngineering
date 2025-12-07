import sys
import os

repo_root = "/Workspace/Repos/DATA ENGINEERING/F1/F1_project"
sys.path.append(repo_root)

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils
import argparse

from f1_pipeline.bronze.i_lap_times import process_lap_times
from f1_pipeline.bronze.i_pit_stops import process_pit_stops
from f1_pipeline.bronze.i_qualifying import process_qualifying
from f1_pipeline.bronze.i_results import process_results
from f1_pipeline.bronze.s_drivers import process_drivers
from f1_pipeline.bronze.s_constructors import process_constructors
from f1_pipeline.bronze.s_races import process_races
from f1_pipeline.bronze.s_circuits import process_circuits


def run_bronze(file_date: str):

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    print(f"=== Ejecutando BRONZE para file_date={file_date} ===")

    process_drivers(spark, file_date, dbutils)
    process_constructors(spark, file_date, dbutils)
    process_races(spark, file_date, dbutils)
    process_circuits(spark, file_date, dbutils)
    process_lap_times(spark, file_date, dbutils)
    process_pit_stops(spark, file_date, dbutils)
    process_qualifying(spark, file_date, dbutils)
    process_results(spark, file_date, dbutils)


    print("=== BRONZE COMPLETADO ===")

# ARGUMENTOS DEL SCRIPT (para Databricks)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--file_date", type=str, required=True)

    args = parser.parse_args()
    run_bronze(args.file_date)