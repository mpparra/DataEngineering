from datetime import datetime, timedelta
from airflow.utils.log.logging_mixin import LoggingMixin

from airflow.models.dag import DAG
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

from include.configs.f1_config import (
    DATABRICKS_CONN_ID,
    BRONZE_JOB_ID,
    SILVER_JOB_ID,
    GOLD_JOB_ID,
    STORAGE_ACCOUNT,
    STORAGE_KEY,
    SENSOR_TIMEOUT_SECS,
    SENSOR_POKE_SECS,
    RAW_DATASETS,
)

from include.sensors.f1_sensor import make_adls_client, bronze_all_datasets_exist

log = LoggingMixin().log

with DAG(
    dag_id="f1_pipeline",
    schedule="@daily",
    start_date=datetime(2021, 3, 21),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data_eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["f1", "sensor", "databricks"],
) as dag:

    def _make_client():
        log.info("Creating ADLS client for storage account: %s", STORAGE_ACCOUNT)
        return make_adls_client(
            storage_account_name=STORAGE_ACCOUNT,
            storage_account_key=STORAGE_KEY,
        )

    def _sensor_callable(**ctx):
        file_date = ctx["ds"]
        log.info("Sensor checking datasets for file_date=%s", file_date)
        result = bronze_all_datasets_exist(
            abfs_client=_make_client(),
            file_date=file_date,
            datasets=RAW_DATASETS,
        )
        log.info("Sensor result for %s: %s", file_date, result)
        return result

    wait_for_raw = PythonSensor(
        task_id="wait_for_raw",
        python_callable=lambda **ctx: bronze_all_datasets_exist(
            abfs_client=_make_client(),
            file_date=ctx["ds"],
            datasets=RAW_DATASETS,
        ),
        poke_interval=SENSOR_POKE_SECS,
        timeout=SENSOR_TIMEOUT_SECS,
        mode="reschedule",
    )

    bronze = DatabricksRunNowOperator(
        task_id="bronze_job",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=BRONZE_JOB_ID,
        python_params=["--file_date", "{{ ds }}"],
    )

    silver = DatabricksRunNowOperator(
        task_id="silver_job",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=SILVER_JOB_ID,
        python_params=["--file_date", "{{ ds }}"],
    )

    gold = DatabricksRunNowOperator(
        task_id="gold_job",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=GOLD_JOB_ID,
    )



    wait_for_raw >> bronze >> silver >> gold

