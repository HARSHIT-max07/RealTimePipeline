from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import random


# -----------------------------
# Task 1
# -----------------------------
def generate_number():
    number = random.randint(1, 10)
    print(f"Generated Number = {number}")
    return number


# -----------------------------
# Task 2
# -----------------------------
def calculate_square(ti):
    number = ti.xcom_pull(task_ids="generate_number")

    square = number * number

    print(f"Received Number = {number}")
    print(f"Square = {square}")

    return square


# -----------------------------
# Task 3
# -----------------------------
def print_result(ti):
    square = ti.xcom_pull(task_ids="calculate_square")

    print("=" * 30)
    print(f"Final Square = {square}")
    print("=" * 30)


with DAG(
    dag_id="xcom_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning", "xcom"],
) as dag:

    task1 = PythonOperator(
        task_id="generate_number",
        python_callable=generate_number,
    )

    task2 = PythonOperator(
        task_id="calculate_square",
        python_callable=calculate_square,
    )

    task3 = PythonOperator(
        task_id="print_result",
        python_callable=print_result,
    )

    task1 >> task2 >> task3