from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

@dag(
    dag_id="lakehouse_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@once",
    catchup=False,
)
def lakehouse_pipeline():

    bronze = BashOperator(
        task_id="bronze_loader",
        bash_command="""
        cd /opt/airflow/lakehouse &&
        python -m spark.bronze_loader
        """
    )

    silver = BashOperator(
        task_id="silver_transform",
        bash_command="""
        cd /opt/airflow/lakehouse &&
        python -m spark.silver_transform
        """
    )

    gold = BashOperator(
        task_id="gold_transform",
        bash_command="""
        cd /opt/airflow/lakehouse &&
        python -m spark.gold_transform
        """
    )

    bronze >> silver >> gold

lakehouse_pipeline()