from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp

def delta_write_or_merge(spark, df, path: str, condition: str, container: str,
                         partition_col: str = None):
    """
    Writes or MERGEs into a Delta table at 'path'.
    - If the table does not exist: creates it (and adds updated_at column).
    - If it exists: MERGE with correct updated_at logic.
    
    container: "silver" or "gold"
        Determines whether to use silver_updated_at or gold_updated_at.
    """
    # Determine updated_at column name
    if container == "silver":
        updated_col = "silver_updated_at"
    elif container == "gold":
        updated_col = "gold_updated_at"
    else:
        raise ValueError("container must be either 'silver' or 'gold'")

    # Check whether Delta table exists
    try:
        delta = DeltaTable.forPath(spark, path)
        exists = True
    except Exception:
        exists = False

    # List of DF columns (used for merge mappings)
    src_cols = df.columns

    # CASE 1 — Table does NOT exist (initial write)
    if not exists:
        print(f"Creating new Delta table at: {path}")

        # Add updated_at on creation
        df = df.withColumn(updated_col, current_timestamp())
        writer = df.write.format("delta").mode("overwrite")
        if partition_col:
            writer = writer.partitionBy(partition_col)
        writer.save(path)
        return

    # CASE 2 — Table EXISTS → MERGE
    print(f"MERGING into existing Delta table at: {path}")
    delta = DeltaTable.forPath(spark, path)

    # MERGE mappings
    update_set = {col: f"src.{col}" for col in src_cols}
    insert_values = {col: f"src.{col}" for col in src_cols}

    # Add updated_at ONLY to affected rows
    update_set[updated_col] = "current_timestamp()"
    insert_values[updated_col] = "current_timestamp()"

    (delta.alias("tgt")
        .merge(df.alias("src"), condition)
        .whenMatchedUpdate(set=update_set)
        .whenNotMatchedInsert(values=insert_values)
        .execute())