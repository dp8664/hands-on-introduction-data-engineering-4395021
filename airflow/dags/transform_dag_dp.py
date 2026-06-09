from datetime import datetime,date
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd

# Define the DAG
with DAG(
    dag_id="DP_transform_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=["example"]
) as dag:

        def transform_data():
            df = pd.read_csv("/workspaces/hands-on-introduction-data-engineering-4395021/lab/manual/top-level-domain-names.csv")
            generic_type_df= df[df["Type"]=='generic']
            today=date.today()
            generic_type_df["Date"]=today.strftime("%y-%m-%d")
            generic_type_df.to_csv("/workspaces/hands-on-introduction-data-engineering-4395021/lab/orchestrated/airflow-transform-data.csv",index=False)


        transform_task = PythonOperator(
            task_id="extract_task",
            python_callable=transform_data,
            dag=dag
         )