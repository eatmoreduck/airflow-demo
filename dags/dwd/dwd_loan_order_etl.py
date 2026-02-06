"""
DWD 层贷款订单合并 ETL
每 10 分钟增量同步

SQL 文件: dwd_loan_order_sync.sql
"""
import os
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook

# 获取当前目录
DAG_DIR = os.path.dirname(os.path.abspath(__file__))


def execute_sql(**context):
    """执行 SQL 文件"""
    # 读取 SQL 文件
    sql_file = os.path.join(DAG_DIR, 'dwd_loan_order_sync.sql')
    with open(sql_file, 'r', encoding='utf-8') as f:
        sql_template = f.read()
    
    # 手动替换时间变量（简单字符串替换）
    sql = sql_template.replace(
        '{{ data_interval_start }}',
        context['data_interval_start'].strftime('%Y-%m-%d %H:%M:%S')
    ).replace(
        '{{ data_interval_end }}',
        context['data_interval_end'].strftime('%Y-%m-%d %H:%M:%S')
    )
    
    # 执行 SQL
    hook = MySqlHook(mysql_conn_id='adb')
    hook.run(sql)
    
    print(f"✓ 同步完成: {context['data_interval_start']} ~ {context['data_interval_end']}")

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

    sync_loan_order = PythonOperator(
        task_id='sync_loan_order',
        python_callable=execute_sql,
    )
