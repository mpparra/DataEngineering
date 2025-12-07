from pyspark.sql.functions import col

def validate_race_results_for_gold(df):
    """
    Validaciones comunes para cualquier cálculo GOLD basado en race_results.
    Aplica validaciones mínimas de integridad que deben cumplirse
    antes de construir standings o rankings.
    """

    if df.count() == 0:
        raise ValueError("Empty race_results dataset. Nothing to process in GOLD layer.")

    # IDs críticos nunca deben ser nulos en Silver master
    critical_ids = ["race_id", "driver_id", "team", "race_year"]
    for c in critical_ids:
        if df.filter(col(c).isNull()).count() > 0:
            raise ValueError(f"Null values detected in '{c}' in Silver master.")

    # race_position válida
    if df.filter(col("race_position") <= 0).count() > 0:
        raise ValueError("Invalid race_position detected (<=0).")

    # points deben ser >= 0
    if df.filter(col("points") < 0).count() > 0:
        raise ValueError("Negative points detected in 'points' column.")

    # Duplicados lógicos a nivel de driver
    if df.groupBy(["race_id","driver_id","team","grid","race_position"]).count().filter("count > 1").count() > 0:
        raise ValueError("Duplicate rows detected for (race_id, driver_id, team, grid,race_position, laps).")

    print("Gold-level common validations passed.")
    return df
