"""
招聘数据城市统计 ETL DAG
从 rds-mysql.jobs 表聚合统计 -> rds-mysql.job_city_stats -> test-db.job_city_stats

流程：
1. aggregate_job_stats: 从源表 jobs 聚合统计，REPLACE INTO 写入中间表 job_city_stats
2. run_datax_sync: 使用 DataxOperator 将中间表数据同步到目标库

配置文件位置：dags/test_etl/job_city_stats_sync.json
"""
import os
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.utils.context import Context
import logging

# 导入自定义 Operator
from operators.datax_operator import DataxOperator

logger = logging.getLogger(__name__)

# ============================================================
# 配置区域
# ============================================================
SOURCE_TABLE = 'jobs'
MIDDLE_TABLE = 'job_city_stats'

# 窗口配置：按天聚合
WINDOW_SIZE = 1  # 天

# Connection IDs
SOURCE_CONN_ID = 'rds-mysql'

# DataX 配置文件（相对于本 DAG 文件的路径）
DATAX_CONFIG_PATH = 'job_city_stats_sync.json'


def aggregate_job_stats(**context) -> None:
    """
    从源表 jobs 聚合统计数据，写入中间表 job_city_stats
    使用 REPLACE INTO 确保幂等性
    """
    logical_date = context.get('logical_date') or context.get('execution_date')
    
    # 计算窗口时间范围（当天）
    window_start = logical_date.replace(hour=0, minute=0, second=0, microsecond=0)
    window_end = window_start + timedelta(days=WINDOW_SIZE)
    
    logger.info(f"聚合窗口: {window_start} 到 {window_end}")
    
    # 连接到 rds-mysql
    hook = MySqlHook(mysql_conn_id=SOURCE_CONN_ID)
    
    # 聚合 SQL - 按城市统计职位数量
    aggregate_sql = f"""
        REPLACE INTO {MIDDLE_TABLE} (window_start, window_end, city_name, job_count)
        SELECT 
            '{window_start.strftime('%Y-%m-%d %H:%M:%S')}' AS window_start,
            '{window_end.strftime('%Y-%m-%d %H:%M:%S')}' AS window_end,
            cityName AS city_name,
            COUNT(*) AS job_count
        FROM {SOURCE_TABLE}
        WHERE cityName IS NOT NULL AND cityName != ''
        GROUP BY cityName
    """
    
    logger.info(f"执行聚合 SQL:\n{aggregate_sql}")
    
    # 执行聚合
    hook.run(aggregate_sql)
    
    # 查询结果统计
    stats_sql = f"""
        SELECT 
            COUNT(*) as total_cities,
            SUM(job_count) as total_jobs
        FROM {MIDDLE_TABLE}
        WHERE window_start = '{window_start.strftime('%Y-%m-%d %H:%M:%S')}'
    """
    result = hook.get_first(stats_sql)
    
    logger.info(f"聚合完成: {result[0]} 个城市, 总计 {result[1]} 个职位")


def task_failure_callback(context: Context) -> None:
    """任务失败回调"""
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    logical_date = context.get('logical_date')
    exception = context.get('exception')

    logger.error(
        f"DAG {dag_id} 中的任务 {task_id} 在 {logical_date} 执行失败。\n"
        f"异常信息: {exception}"
    )


# 默认参数
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': task_failure_callback,
}

# 定义 DAG
with DAG(
    'job_city_stats_etl',
    default_args=default_args,
    description='招聘数据城市统计 ETL - jobs → job_city_stats → ADB',
    schedule=None,  # 手动触发
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'datax', 'job_stats', 'aggregation'],
) as dag:

    # 任务 1: 聚合统计数据到中间表
    aggregate = PythonOperator(
        task_id='aggregate_job_stats',
        python_callable=aggregate_job_stats,
    )

    # 任务 2: 使用 DataxOperator 同步数据
    # JSON 配置文件在同目录下：job_city_stats_sync.json
    # 配置中使用 connId 自动填充连接参数
    run_datax = DataxOperator(
        task_id='run_datax_sync',
        json_config=DATAX_CONFIG_PATH,
    )

    # 定义任务依赖关系
    aggregate >> run_datax
