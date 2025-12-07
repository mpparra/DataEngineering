from airflow.models import Variable


DATABRICKS_CONN_ID = "DATABRICKS_DEFAULT"


BRONZE_JOB_ID = Variable.get("BRONZE_JOB_ID")
SILVER_JOB_ID = Variable.get("SILVER_JOB_ID")
GOLD_JOB_ID   = Variable.get("GOLD_JOB_ID")


STORAGE_ACCOUNT = Variable.get("AZ_STORAGE_ACCOUNT_NAME")
STORAGE_KEY     = Variable.get("AZ_STORAGE_ACCOUNT_KEY")


SENSOR_TIMEOUT_SECS = 60 * 30     # 30 minutos
SENSOR_POKE_SECS = 30             # cada 30 segundos


RAW_DATASETS = [
    "circuits",
    "drivers",
    "lap_times",
    "pit_stops",
    "qualifying",
    "races",
    "constructors",
    "results"
]
