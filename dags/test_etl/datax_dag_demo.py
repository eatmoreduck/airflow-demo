# -*- coding: utf-8 -*-
"""
使用 DataxOperator 的示例 DAG

演示如何使用 connId 自动填充连接参数，
无需在代码中硬编码数据库连接信息。
"""
from datetime import datetime, timedelta

from airflow import DAG

# 导入自定义 Operator
from operators.datax_operator import DataxOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with (DAG(
    'datax_operator_demo',
    default_args=default_args,
    description='DataxOperator 使用示例',
    schedule=None,  # 手动触发
    catchup=False,
    tags=['demo', 'datax'],
) as dag):
    
    # 方式1: 从 JSON 文件加载配置
    # sync_from_file = DataxOperator(
    #     task_id='sync_users_from_file',
    #     json_config='/opt/airflow/datax/job/test_etl/users_sync.json',
    # )
    
    # 方式2: 直接传入 JSON 字符串（适合动态生成配置）
    sync_from_string = DataxOperator(
        task_id='sync_users_from_string',
        json_config='''
        {
            "job": {
                "content": [{
                    "reader": {
                        "name": "mysqlreader",
                        "parameter": {
                            "connId": "test-db",
                            "column": ["k", "c", "pad"],
                            "connection": [{"querySql": ["SELECT k, c, pad FROM sbtest1"]}]
                        }
                    },
                    "writer": {
                        "name": "mysqlwriter",
                        "parameter": {
                            "connId": "test-db",
                            "column": ["k", "c", "pad"],
                            "writeMode": "replace",
                            "connection": [{"table": ["sbtest_copy"]}]
                        }
                    }
                }],
                "setting": {"speed": {"channel": 2}}
            }
        }
        ''',
    )
    
    # 任务顺序执行
    # sync_from_file >>
    sync_from_string
