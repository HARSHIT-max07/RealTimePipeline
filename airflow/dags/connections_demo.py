from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from datetime import datetime
import logging


with DAG(
    dag_id="connections_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "connections"],
):

    @task
    def show_connection():

        conn = BaseHook.get_connection("postgres_local")

        logging.info("=" * 40)
        logging.info(f"Connection ID : {conn.conn_id}")
        logging.info(f"Host          : {conn.host}")
        logging.info(f"Port          : {conn.port}")
        logging.info(f"Database      : {conn.schema}")
        logging.info(f"Username      : {conn.login}")
        logging.info("=" * 40)

    show_connection()