from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="bash_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "bash"],
) as dag:

    hello_task = BashOperator(
        task_id="run_hello_script",
        bash_command="python /opt/airflow/dags/scripts/hello.py",
    )