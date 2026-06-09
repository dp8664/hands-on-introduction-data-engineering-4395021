from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

# Define the DAG
with DAG(
    dag_id="extract_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=["example"]
) as dag:

    hello_task = BashOperator(
        task_id="extract_task",
        bash_command='wget https://raw.githubusercontent.com/LinkedInLearning/hands-on-introduction-data-engineering-4395021/main/data/top-level-domain-names.csv -O /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow_extract_data.csv'
    )