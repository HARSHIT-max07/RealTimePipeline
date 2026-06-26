from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def say_hello():
    print("=" * 40)
    print("Hello! This DAG was executed by Airflow Scheduler.")
    print("=" * 40)


with DAG(
    dag_id="schedule_demo",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["learning", "schedule"],
) as dag:

    hello_task = PythonOperator(
        task_id="say_hello",
        python_callable=say_hello,
    )

    hello_task