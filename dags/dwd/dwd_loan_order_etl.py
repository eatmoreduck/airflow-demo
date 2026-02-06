"""
DWD 层贷款订单合并 ETL
每 10 分钟增量同步

SQL 文件: dwd_loan_order_sync.sql
"""
import os
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.mysql.operators.mysql import MySqlOperator

# 获取当前目录
DAG_DIR = os.path.dirname(os.path.abspath(__file__))

with DAG(
    'dwd_loan_order_etl',
    description='DWD贷款订单合并 - 10分钟增量',
    schedule='*/10 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'dwd', 'loan_order'],
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=2),
    },
) as dag:

    sync_loan_order = MySqlOperator(
        task_id='sync_loan_order',
        mysql_conn_id='adb',
        sql='dwd_loan_order_sync.sql',
    )
