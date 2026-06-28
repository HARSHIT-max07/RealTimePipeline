from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="test_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@once",
    catchup=False,
) as dag:

    BashOperator(
        task_id="hello",
        bash_command="echo hello"
    )