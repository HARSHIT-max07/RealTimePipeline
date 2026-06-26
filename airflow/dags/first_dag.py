from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime


def choose_branch():
    number = 75

    print(f"Number is: {number}")

    if number >= 50:
        return "big_number"
    else:
        return "small_number"


def big_task():
    print("The number is BIG.")


def small_task():
    print("The number is SMALL.")


with DAG(
    dag_id="first_dag",
    start_date=datetime(2026, 6, 26),
    schedule=None,
    catchup=False,
    tags=["learning"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    branch = BranchPythonOperator(
        task_id="check_number",
        python_callable=choose_branch,
    )

    big = PythonOperator(
        task_id="big_number",
        python_callable=big_task,
    )

    small = PythonOperator(
        task_id="small_number",
        python_callable=small_task,
    )

    finish = EmptyOperator(
        task_id="finish",
        trigger_rule="none_failed_min_one_success",
    )

    start >> branch
    branch >> big >> finish
    branch >> small >> finish