from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    "owner": "dash",
    "start_date": datetime(2025, 9, 18),
    "retries": 1,
}

with DAG(
    dag_id="okr_ee_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["okr", "ee"],
) as dag:

    test_task = BashOperator(
        task_id="print_hello",
        bash_command="echo 'Hello from OKR EE DAG!'"
    )

    test_task

