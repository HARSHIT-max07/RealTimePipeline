from airflow.decorators import dag, task
from datetime import datetime


@dag(
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["learning", "taskflow"],
)
def taskflow_demo():

    @task
    def get_number():
        print("Generating number...")
        return 10

    @task
    def square(number):
        result = number ** 2
        print(f"Square = {result}")
        return result

    @task
    def show(result):
        print("=" * 40)
        print(f"Final Result = {result}")
        print("=" * 40)

    number = get_number()
    answer = square(number)
    show(answer)


taskflow_demo()