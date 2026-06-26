from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime
import random


def choose_branch():
    number = random.randint(1, 10)
    print(f"Generated Number: {number}")

    if number % 2 == 0:
        return "even_task"
    else:
        return "odd_task"


def even():
    print("Even Number Selected")


def odd():
    print("Odd Number Selected")


with DAG(
    dag_id="branch_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "branch"],
) as dag:

    branch = BranchPythonOperator(
        task_id="choose_branch",
        python_callable=choose_branch,
    )

    even_task = PythonOperator(
        task_id="even_task",
        python_callable=even,
    )

    odd_task = PythonOperator(
        task_id="odd_task",
        python_callable=odd,
    )

    finish = EmptyOperator(
        task_id="finish",
        trigger_rule="none_failed_min_one_success",
    )

    branch >> [even_task, odd_task]
    even_task >> finish
    odd_task >> finish