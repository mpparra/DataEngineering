from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp

def prepare_gold_table(spark, df, table_path: str, table_name: str, partition_col: str = None):
    """
    Creates an external GOLD Delta table + registers it in catalog.
    Ensures the table contains 'gold_updated_at' column for MERGE operations.
    Returns:
        True  -> table created (initial load)
        False -> table already exists (MERGE required)
    """
    table_exists = spark._jsparkSession.catalog().tableExists(table_name)

    if table_exists:
        print(f"Gold table already exists: {table_name}")
        return False

    print(f"Creating GOLD table for first time at: {table_path}")

    # Ensure gold_updated_at exists BEFORE first write
    df = df.withColumn("gold_updated_at", current_timestamp())

    writer = df.write.format("delta").mode("overwrite")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(table_path)

    # Register external table
    spark.sql(f"""
        CREATE TABLE {table_name}
        USING DELTA
        LOCATION '{table_path}'
    """)

    print(f"Registered GOLD table: {table_name}")
    return True

