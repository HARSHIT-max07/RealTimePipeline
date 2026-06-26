from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from datetime import datetime
import logging


with DAG(
    dag_id="variables_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "variables"],
):

    @task
    def show_variables():

        project_name = Variable.get(
            "project_name",
            default_var="RealTimePipeline"
        )

        environment = Variable.get(
            "environment",
            default_var="Development"
        )

        logging.info("=" * 40)
        logging.info(f"Project : {project_name}")
        logging.info(f"Environment : {environment}")
        logging.info("=" * 40)

    show_variables()