import datetime as dt
from airflow import DAG
from airflow_dbt.operators.dbt_operator import DbtRunOperator
with DAG(
    dag_id="dtp_dk_test",
    description="this is dev testing dag",
    start_date=dt.datetime(2022, 8, 12),
    schedule_interval='0 0 1 * *',
    catchup=False,
    tags=['project:dtp', 'env:dev'],
    default_view='graph'
) as dag:
    dim_airport_h2 = DbtRunOperator(
        task_id='dim_airport_h2',
dir='/home/aafadmin/dbt_snowflake/dtp_dev',
        select='airport',
        dag=dag,
    )