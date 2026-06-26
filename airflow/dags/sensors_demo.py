from airflow import DAG
from airflow.decorators import task
from airflow.sensors.filesystem import FileSensor
from datetime import datetime
import logging


with DAG(
    dag_id="sensors_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "sensor"],
):

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="sample.txt",
        fs_conn_id="fs_default",
        poke_interval=5,
        timeout=60,
    )

    @task
    def file_found():
        logging.info("🎉 File found! Continuing the pipeline.")

    wait_for_file >> file_found()