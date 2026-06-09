from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

# Define the DAG
with DAG(
    dag_id="two_task_bash",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=["example"]
) as dag:

    hello_task = BashOperator(
        task_id="say_hello",
        bash_command="echo 'Hello from BashOperator!'"
    )

    hello_task_1 = BashOperator(
        task_id="say_hello_2",
        bash_command="echo 'Hello from BashOperator!' && sleep 5s && echo 'This is time $(date)'"
    )

    hello_task >> hello_task_1