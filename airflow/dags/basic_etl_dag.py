from datetime import datetime,date
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import pandas as pd

# Define the DAG
with DAG(
    dag_id="dp_ETL_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=["example"]
) as dag:

        extract_task = BashOperator(
            task_id="extract_task",
            bash_command='wget https://raw.githubusercontent.com/LinkedInLearning/hands-on-introduction-data-engineering-4395021/main/data/top-level-domain-names.csv -O /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow_extract_data.csv'
        )
        def transform_data():
            df = pd.read_csv("/workspaces/hands-on-introduction-data-engineering-4395021/lab/manual/top-level-domain-names.csv")
            generic_type_df= df[df["Type"]=='generic']
            today=date.today()
            generic_type_df["Date"]=today.strftime("%y-%m-%d")
            generic_type_df.to_csv("/workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transform-data.csv",index=False)


        transform_task = PythonOperator(
            task_id="transform_task",
            python_callable=transform_data,
            dag=dag
         )
        
        load_task = BashOperator(
            task_id="load_task",
            bash_command='echo -e ".separator ","" "\n.import --skip 1 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transform-data.csv top_level_domains" |sqlite3 /workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-load-db.db',
            dag=dag
        )

extract_task >> transform_task >> load_task