import sys
repo_root = "/Workspace/Repos/DATA ENGINEERING/F1/F1_project"
sys.path.append(repo_root)

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils
import argparse

from f1_pipeline.silver.a_race_results_validations import validate_race_results
from f1_pipeline.silver.b_race_results_joins import join_race_results
from f1_pipeline.silver.c_race_results_merge import merge_race_results
from f1_pipeline.silver.d_race_results_optimize import optimize_race_results


def run_silver(file_date: str):

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    print(f"=== Ejecutando SILVER para file_date={file_date} ===")

    # 1. Validaciones
    print("→ Validando Silver...")
    validate_race_results(spark, file_date, dbutils)

    # 2. Joins
    print("→ Realizando joins...")
    join_race_results(spark, file_date, dbutils)

    # 3. Merge real con tabla Silver master
    print("→ Ejecutando MERGE...")
    merge_race_results(spark, file_date, dbutils)

    # 4. Optimización (Z-ORDER)
    print("→ Ejecutando OPTIMIZE + ZORDER...")
    optimize_race_results(spark, dbutils)

    print("=== SILVER COMPLETADO ===")

# ARGUMENTOS (para Databricks / Airflow)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--file_date", type=str, required=True)

    args = parser.parse_args()
    run_silver(args.file_date)
