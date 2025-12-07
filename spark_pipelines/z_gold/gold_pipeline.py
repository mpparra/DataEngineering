import sys
repo_root = "/Workspace/Repos/DATA ENGINEERING/F1/F1_project"
sys.path.append(repo_root)

from pyspark.sql import SparkSession
from pyspark.dbutils import DBUtils
import argparse

from f1_pipeline.z_gold.race_year_2006.constructor_standings_2006 import build_constructor_standings_2006
from f1_pipeline.z_gold.race_year_2006.driver_standings_2006 import build_driver_standings_2006
from f1_pipeline.z_gold.historic_unified_scoring.historic_global_driver_st import historic_global_driver_standings
from f1_pipeline.z_gold.historic_unified_scoring.historic_global_constructor_st import historic_global_constructor_standings


def run_gold():

    spark = SparkSession.builder.getOrCreate()
    dbutils = DBUtils(spark)

    print("=== Ejecutando GOLD ===")

    # 1. Standings por temporada
    print("→ Standings de constructores 2006...")
    build_constructor_standings_2006(spark, dbutils)

    print("→ Standings de pilotos 2006...")
    build_driver_standings_2006(spark, dbutils)

    # 2. Rankings históricos
    print("→ Ranking histórico de pilotos...")
    historic_global_driver_standings(spark, dbutils)

    print("→ Ranking histórico de constructores...")
    historic_global_constructor_standings(spark, dbutils)

    print("=== GOLD COMPLETADO ===")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()  # No file_date requerido para gold
    args = parser.parse_args()

    run_gold()

