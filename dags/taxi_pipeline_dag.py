from airflow.sdk import dag, task
from datetime import datetime, timedelta
import os

default_args={
    "retries":3,
    "retry_delay":timedelta(minutes=5),
    "retry_exponential_backoff":True,
    "execution_timeout":timedelta(hours=1)
}

@dag(
    dag_id="taxi_data_pipeline",
    schedule="0 6 1 * *",
    start_date=datetime(2025, 1, 1),
    end_date=datetime(2025, 12, 31),
    catchup=True,
    tags=["taxi", "pyspark", "portfolio"],
    default_args=default_args
)

def taxi_pipeline():

    @task
    def validar_raw(data_interval_start=None):
        ruta = f"/opt/airflow/data/raw/yellow_tripdata_{data_interval_start.strftime('%Y-%m')}.parquet"
        if os.path.exists(ruta):
            return ruta
        else:
            raise FileNotFoundError(f'No existe la ruta: {ruta}')

    @task.bash
    def transformar(ruta, data_interval_start=None):
        return f"""
        RAW_PATH={ruta} \
        DATA_BASE_PATH=/opt/airflow \
        S3_ENDPOINT=http://localstack:4566 \
        PROCESS_MONTH={data_interval_start.strftime('%Y-%m')} \
        python /opt/airflow/transformation/transform.py
        """

    ruta = validar_raw()
    transformar(ruta)

taxi_pipeline()