from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

# Define the DAG
with DAG(
    dag_id="Dp_load_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=["example"]
) as dag:

    load_task = BashOperator(
        task_id="load_task",
        bash_command='echo -e ".separator ","" "\n.import --skip 1 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transform-data.csv top_level_domains" |sqlite3 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-load-db.db',
        dag=dag
    )

