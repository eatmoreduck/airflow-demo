"""
招聘数据城市统计 ETL DAG
从 rds-mysql.jobs 表聚合统计 -> rds-mysql.job_city_stats -> test-db.job_city_stats

流程：
1. aggregate_job_stats: 从源表 jobs 聚合统计，REPLACE INTO 写入中间表 job_city_stats
2. generate_datax_config: 动态生成 DataX 配置
3. run_datax_sync: 使用 DataX 将中间表数据同步到目标 ADB
4. validate_data: 验证数据同步结果
"""
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
from airflow.utils.context import Context
import os
import json
import logging

logger = logging.getLogger(__name__)

# ============================================================
# 配置区域
# ============================================================
SOURCE_TABLE = 'jobs'
MIDDLE_TABLE = 'job_city_stats'
TARGET_TABLE = 'job_city_stats'

# 窗口配置：按天聚合
WINDOW_SIZE = 1  # 天

# Connection IDs
SOURCE_CONN_ID = 'rds-mysql'
TARGET_CONN_ID = 'test-db'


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


def generate_datax_config(**context) -> str:
    """
    动态生成 DataX 配置文件 - 从中间表同步到目标表
    """
    logical_date = context.get('logical_date') or context.get('execution_date')
    
    # 从 Airflow Connections 获取凭据
    source_hook = MySqlHook(mysql_conn_id=SOURCE_CONN_ID)
    source_conn = source_hook.get_connection(SOURCE_CONN_ID)
    
    target_hook = MySqlHook(mysql_conn_id=TARGET_CONN_ID)
    target_conn = target_hook.get_connection(TARGET_CONN_ID)

    config = {
        "job": {
            "setting": {
                "speed": {
                    "channel": 2,
                    "byte": 1048576
                },
                "errorLimit": {
                    "record": 0,
                    "percentage": 0.02
                }
            },
            "content": [
                {
                    "reader": {
                        "name": "mysqlreader",
                        "parameter": {
                            "username": source_conn.login,
                            "password": source_conn.password,
                            "column": [
                                "window_start",
                                "window_end",
                                "city_name",
                                "job_count"
                            ],
                            "connection": [
                                {
                                    "table": [MIDDLE_TABLE],
                                    "jdbcUrl": [
                                        f"jdbc:mysql://{source_conn.host}:{source_conn.port}/{source_conn.schema}?useUnicode=true&characterEncoding=utf8"
                                    ]
                                }
                            ]
                        }
                    },
                    "writer": {
                        "name": "mysqlwriter",
                        "parameter": {
                            "username": target_conn.login,
                            "password": target_conn.password,
                            "column": [
                                "window_start",
                                "window_end",
                                "city_name",
                                "job_count"
                            ],
                            "connection": [
                                {
                                    "jdbcUrl": f"jdbc:mysql://{target_conn.host}:{target_conn.port}/{target_conn.schema}?useUnicode=true&characterEncoding=utf8",
                                    "table": [TARGET_TABLE]
                                }
                            ],
                            "preSql": [],
                            "postSql": [],
                            "writeMode": "replace",
                            "batchSize": 1024
                        }
                    }
                }
            ]
        }
    }

    # 生成唯一配置文件名
    timestamp = logical_date.strftime('%Y%m%d%H%M%S')
    config_filename = f"datax_job_city_stats_{timestamp}.json"

    # 保存到 datax/job/test_etl 目录
    config_dir = '/opt/airflow/datax/job/test_etl'
    os.makedirs(config_dir, exist_ok=True)
    config_path = os.path.join(config_dir, config_filename)

    with open(config_path, 'w') as f:
        json.dump(config, f, indent=4)

    logger.info(f"DataX 配置文件已生成: {config_path}")
    return config_path


def validate_data(**context) -> None:
    """
    验证数据同步结果
    """
    middle_hook = MySqlHook(mysql_conn_id=SOURCE_CONN_ID)
    target_hook = MySqlHook(mysql_conn_id=TARGET_CONN_ID)

    # 查询中间表行数
    middle_count = middle_hook.get_first(f"SELECT COUNT(*) FROM {MIDDLE_TABLE}")[0]

    # 查询目标表行数
    target_count = target_hook.get_first(f"SELECT COUNT(*) FROM {TARGET_TABLE}")[0]

    logger.info(f"中间表 ({MIDDLE_TABLE}) 记录数: {middle_count}")
    logger.info(f"目标表 ({TARGET_TABLE}) 记录数: {target_count}")

    # 计算差异
    if middle_count > 0:
        diff_ratio = abs(middle_count - target_count) / middle_count
        threshold = 0.01  # 1% 阈值

        if diff_ratio <= threshold:
            logger.info(f"数据同步验证成功！差异率: {diff_ratio:.2%}")
        else:
            raise ValueError(
                f"数据同步验证失败！中间表: {middle_count}, 目标表: {target_count}, "
                f"差异率: {diff_ratio:.2%}"
            )
    else:
        if middle_count == target_count:
            logger.info("数据同步验证成功！中间表和目标表均为空。")
        else:
            raise ValueError(
                f"数据同步验证失败！中间表为空但目标表有 {target_count} 条记录"
            )


def task_failure_callback(context: Context) -> None:
    """任务失败回调"""
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context['execution_date']
    exception = context.get('exception')

    logger.error(
        f"DAG {dag_id} 中的任务 {task_id} 在 {execution_date} 执行失败。\n"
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
    schedule=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'datax', 'job_stats', 'aggregation'],
) as dag:

    # 任务 1: 聚合统计数据到中间表
    aggregate = PythonOperator(
        task_id='aggregate_job_stats',
        python_callable=aggregate_job_stats,
    )

    # 任务 2: 生成 DataX 配置
    generate_config = PythonOperator(
        task_id='generate_datax_config',
        python_callable=generate_datax_config,
    )

    # 任务 3: 执行 DataX 数据同步
    run_datax = BashOperator(
        task_id='run_datax_sync',
        bash_command='python {{ var.value.DATAX_HOME }}/bin/datax.py "{{ ti.xcom_pull(task_ids=\'generate_datax_config\') }}"',
    )

    # 定义任务依赖关系
    aggregate >> generate_config >> run_datax
