def optimize_table(spark, table_path: str, zorder_cols: list = None):
    """
    Run Delta Lake OPTIMIZE on a Delta table PATH.
    Supports optional Z-ORDER.
    table_path must be a physical path (abfss://...).
    """
    print(f"Running OPTIMIZE on path: {table_path}")

    try:
        if zorder_cols:
            optimize_sql = f"""
                OPTIMIZE delta.`{table_path}`
                ZORDER BY ({", ".join(zorder_cols)})
            """
        else:
            optimize_sql = f"""
                OPTIMIZE delta.`{table_path}`
            """

        spark.sql(optimize_sql)
        print(f"OPTIMIZE completed (Z-ORDER: {zorder_cols})")

    except Exception as e:
        print(f"Error optimizing path {table_path}: {e}")

