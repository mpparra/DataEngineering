def bronze_raw(storage, dataset, file_date=None):
    base = f"abfss://bronze@{storage}.dfs.core.windows.net/raw/{dataset}"
    return f"{base}/{file_date}" if file_date else base

def bronze_processed(storage, dataset, file_date=None):
    base = f"abfss://bronze@{storage}.dfs.core.windows.net/processed/{dataset}"
    return f"{base}/{file_date}" if file_date else base

# --- SILVER ---------------------------------------------------------

def silver_temp_valid(storage, table, file_date):
    return f"abfss://silver@{storage}.dfs.core.windows.net/_temp/valid/{table}/{file_date}"

def silver_temp_joined(storage, table, file_date):
    return f"abfss://silver@{storage}.dfs.core.windows.net/_temp/joined/{table}/{file_date}"

def silver_master(storage, table):
    return f"abfss://silver@{storage}.dfs.core.windows.net/master/{table}"

# --- GOLD -----------------------------------------------------------

def gold_table(storage, table):
    return f"abfss://gold@{storage}.dfs.core.windows.net/{table}"
