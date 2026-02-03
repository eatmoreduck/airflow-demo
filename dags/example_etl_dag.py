"""
示例 ETL DAG - MySQL 到阿里云 ADB 3.0 数据同步
使用 DataX 进行数据抽取和加载

配置说明：
1. 复制 .env.example 为 .env 并配置环境变量
2. 在 Airflow Web UI 中配置连接：rds-mysql 和 test-db
3. 在 Airflow Web UI 的 Admin -> Variables 中配置业务参数：
   - etl_source_table: 源表名
   - etl_target_table: 目标表名
   - etl_validation_threshold: 验证阈值
   - datax_channel: DataX 并发通道数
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
# 配置区域 - 优先从 Airflow Variables 获取
# ============================================================
SOURCE_TABLE = Variable.get('etl_source_table', default_var='users')
TARGET_TABLE = Variable.get('etl_target_table', default_var='users')
# 数据验证阈值：允许源表和目标表的记录数差异（百分比）
VALIDATION_THRESHOLD = float(Variable.get('etl_validation_threshold', default_var='0.01'))

# 必需的环境变量（仅保留基础设施相关）
REQUIRED_ENV_VARS = [
    'DATAX_HOME',
]


def validate_environment() -> None:
    """
    验证所有必需的环境变量是否已设置

    Raises:
        ValueError: 如果有必需的环境变量未设置
    """
    missing_vars = [var for var in REQUIRED_ENV_VARS if not os.getenv(var)]
    if missing_vars:
        raise ValueError(
            f"缺少必需的环境变量: {', '.join(missing_vars)}。"
            f"请检查 .env 文件配置。"
        )
    logger.info("环境变量验证通过")


def task_failure_callback(context: Context) -> None:
    """
    任务失败时的回调函数

    Args:
        context: Airflow 任务上下文
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    execution_date = context.get('logical_date') or context.get('execution_date')
    exception = context.get('exception')

    logger.error(
        f"DAG {dag_id} 中的任务 {task_id} 在 {execution_date} 执行失败。\n"
        f"异常信息: {exception}"
    )

    # 这里可以添加更多的失败处理逻辑，例如：
    # - 发送邮件通知
    # - 发送钉钉/企业微信通知
    # - 写入监控日志


def generate_datax_config(**context) -> str:
    """
    动态生成 DataX 配置文件

    使用临时文件避免多个 DAG 实例之间的冲突

    Returns:
        str: 生成的配置文件路径
    """
    # 验证环境变量
    validate_environment()

    # 获取配置（优先从触发参数获取，其次从 Variables 获取）
    conf = context.get('dag_run').conf if context.get('dag_run') else {}

    # 动态确定表名
    test_prefix = conf.get('table_prefix', '')
    source_table_final = Variable.get('etl_source_table', default_var=SOURCE_TABLE)
    target_table_final = conf.get('target_table_override', Variable.get('etl_target_table', default_var=TARGET_TABLE))

    if test_prefix:
        target_table_final = f"{test_prefix}{target_table_final}"
        logger.info(f"测试模式：目标表已重定向至 {target_table_final}")

    # 从 Airflow Connections 获取凭据
    from airflow.providers.mysql.hooks.mysql import MySqlHook

    source_hook = MySqlHook(mysql_conn_id='rds-mysql')
    source_conn = source_hook.get_connection('rds-mysql')
        
    target_hook = MySqlHook(mysql_conn_id='test-db')
    target_conn = target_hook.get_connection('test-db')

    config = {
        "job": {
            "setting": {
                "speed": {
                    "channel": int(Variable.get('datax_channel', default_var='3')),
                    "byte": int(Variable.get('datax_byte_limit', default_var='1048576'))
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
                            "column": ["*"],
                            "splitPk": Variable.get('etl_split_pk', default_var='id'),
                            "connection": [
                                {
                                    "table": [source_table_final],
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
                            "column": ["*"],
                            "connection": [
                                {
                                    "jdbcUrl": f"jdbc:mysql://{target_conn.host}:{target_conn.port}/{target_conn.schema}?useUnicode=true&characterEncoding=utf8",
                                    "table": [target_table_final]
                                }
                            ],
                            "preSql": Variable.get('etl_presql', default_var='').split(';') if Variable.get(
                                'etl_presql', default_var='') else [],
                            "postSql": Variable.get('etl_postsql', default_var='').split(';') if Variable.get(
                                'etl_postsql', default_var='') else [],
                            "writeMode": Variable.get('etl_write_mode', default_var='insert'),
                            "batchSize": int(Variable.get('etl_batch_size', default_var='1024'))
                        }
                    }
                }
            ]
        }
    }

    # 使用临时文件避免路径冲突，文件名包含 dag_id 和 logical_date
    logical_date = context.get('logical_date') or context.get('execution_date', datetime.now())
    timestamp = logical_date.strftime('%Y%m%d%H%M%S')
    safe_dag_id = context['dag'].dag_id.replace('-', '_')
    config_filename = f"datax_config_{safe_dag_id}_{timestamp}.json"

    # 保存到 datax/job 目录
    config_dir = '/opt/airflow/datax/job'
    os.makedirs(config_dir, exist_ok=True)
    config_path = os.path.join(config_dir, config_filename)

    with open(config_path, 'w') as f:
        json.dump(config, f, indent=4)

    logger.info(f"DataX 配置文件已生成: {config_path}")
    return config_path


def validate_data(**context) -> None:
    """
    验证数据同步结果

    允许源表和目标表有小的差异（阈值可配置）

    Raises:
        ValueError: 如果数据同步验证失败
    """
    # 重新确定表名
    source_table_final = Variable.get('etl_source_table', default_var=SOURCE_TABLE)
    target_table_final = Variable.get('etl_target_table', default_var=TARGET_TABLE)

    # 检查是否有测试覆盖
    conf = context.get('dag_run').conf if context.get('dag_run') else {}
    test_prefix = conf.get('table_prefix', '')
    if test_prefix:
        target_table_final = f"{test_prefix}{target_table_final}"

    source_hook = MySqlHook(mysql_conn_id='rds-mysql')
    target_hook = MySqlHook(mysql_conn_id='test-db')

    # 查询源表行数
    source_count = source_hook.get_first(f"SELECT COUNT(*) FROM {source_table_final}")[0]

    # 查询目标表行数
    target_count = target_hook.get_first(f"SELECT COUNT(*) FROM {target_table_final}")[0]

    logger.info(f"源表 ({source_table_final}) 记录数: {source_count}")
    logger.info(f"目标表 ({target_table_final}) 记录数: {target_count}")

    # 计算差异阈值
    if source_count > 0:
        diff_ratio = abs(source_count - target_count) / source_count
        threshold = float(Variable.get('etl_validation_threshold', default_var=str(VALIDATION_THRESHOLD)))

        if diff_ratio <= threshold:
            logger.info(
                f"数据同步验证成功！差异率: {diff_ratio:.2%} (阈值: {threshold:.2%})"
            )
        else:
            raise ValueError(
                f"数据同步验证失败！源表: {source_count}, 目标表: {target_count}, "
                f"差异率: {diff_ratio:.2%} (阈值: {threshold:.2%})"
            )
    else:
        if source_count == target_count:
            logger.info("数据同步验证成功！源表和目标表均为空。")
        else:
            raise ValueError(
                f"数据同步验证失败！源表为空但目标表有 {target_count} 条记录"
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
        'example_mysql_to_adb_etl',
        default_args=default_args,
        description='MySQL 到 ADB 3.0 的 ETL 示例',
        schedule=timedelta(days=1),
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=['etl', 'datax', 'mysql', 'adb'],
        user_defined_macros={
            'source_table': SOURCE_TABLE,
            'target_table': TARGET_TABLE,
        },
) as dag:
    # 任务 1: 生成 DataX 配置
    generate_config = PythonOperator(
        task_id='generate_datax_config',
        python_callable=generate_datax_config,
    )

    # 任务 2: 执行 DataX 数据同步
    # 注意：配置文件路径通过 XCom 传递，不会在日志中显示完整内容
    run_datax = BashOperator(
        task_id='run_datax_sync',
        bash_command='python {{ var.value.DATAX_HOME }}/bin/datax.py "{{ ti.xcom_pull(task_ids=\'generate_datax_config\') }}"',
    )

    # 任务 3: 验证数据
    validate = PythonOperator(
        task_id='validate_data',
        python_callable=validate_data,
    )

    # 定义任务依赖关系
    generate_config >> run_datax >> validate
