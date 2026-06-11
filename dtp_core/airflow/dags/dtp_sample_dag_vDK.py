import datetime as dt
from airflow import DAG
from datetime import datetime
from airflow_dbt.operators.dbt_operator import (
    DbtRunOperator,
    DbtSnapshotOperator,
)
from airflow.models import Variable
 
dag = DAG(
    dag_id = "dtp_dk_test",
    description="this is dk testing dag",
    start_date=dt.datetime(2022, 8, 12),
    schedule_interval='0 0 1 * *',
    catchup=False,
    tags = ['project:dtp','env:prod'],
    default_view='graph'
)
 
dim_airport_h2 = DbtRunOperator(
    task_id='dim_airport_h2',
    dir='/dbt/dbtprojects/dtp/',
    select='airport',
    #profiles_dir='/home/aafadmin/.dbt/',
    #profile='dtp',
    dag=dag,
)
 
dim_airport_h2