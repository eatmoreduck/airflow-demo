"""
本地调试 DAG 脚本
可以在 IDE 中直接运行，支持断点调试

使用方法:
1. 复制 .env.example 为 .env 并配置数据库连接
2. 在 IDE 中打开此文件
3. 在需要调试的代码处打断点
4. 右键 "Debug 'debug_dag'"
"""
import os
import sys
from datetime import datetime, timezone
from unittest.mock import Mock, MagicMock, patch
from pathlib import Path

# 添加项目路径
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)
sys.path.insert(0, os.path.join(PROJECT_ROOT, 'dags'))


def load_env_file():
    """
    加载 .env 文件中的环境变量
    """
    env_file = Path(PROJECT_ROOT) / '.env'
    if not env_file.exists():
        print(f"警告: {env_file} 不存在，使用 .env.example")
        env_file = Path(PROJECT_ROOT) / '.env.example'
    
    if env_file.exists():
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ.setdefault(key, value)
        print(f"已加载环境变量: {env_file}")


# 加载环境变量（连接 Airflow metastore）
load_env_file()


def setup_connections_from_metastore():
    """
    从 Airflow metastore 读取 Connection 并返回缓存
    
    :return: dict[conn_id, Connection]
    """
    from airflow.sdk.definitions.connection import Connection as SdkConnection
    from cryptography.fernet import Fernet, InvalidToken
    
    connections = {}
    
    db_url = os.environ.get('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN')
    if not db_url:
        print("警告: 未配置 AIRFLOW__DATABASE__SQL_ALCHEMY_CONN，无法读取 metastore")
        return connections
    
    # 获取 Fernet key 用于解密密码
    fernet_key = os.environ.get('AIRFLOW__CORE__FERNET_KEY')
    fernet = None
    if fernet_key:
        try:
            fernet = Fernet(fernet_key.encode())
            print(f"已加载 Fernet Key: {fernet_key[:10]}...")
        except Exception as e:
            print(f"警告: Fernet Key 无效: {e}")
    
    def decrypt_password(encrypted_password):
        """解密密码"""
        if not encrypted_password:
            return None
        if not fernet:
            return encrypted_password  # 没有 fernet key，返回原始值
        try:
            return fernet.decrypt(encrypted_password.encode()).decode()
        except InvalidToken:
            # 可能是未加密的明文密码
            return encrypted_password
        except Exception:
            return encrypted_password
    
    try:
        from sqlalchemy import create_engine, text
        engine = create_engine(db_url)
        
        with engine.connect() as conn:
            result = conn.execute(text("""
                SELECT conn_id, conn_type, host, port, `schema`, login, password, extra
                FROM connection
            """))
            
            for row in result:
                conn_id, conn_type, host, port, schema, login, password, extra = row
                
                # 解密密码
                decrypted_password = decrypt_password(password)
                
                # 打印调试信息（密码只显示前几位）
                print(f"\n  [{conn_id}]")
                print(f"    host: {host}:{port}")
                print(f"    login: {login}")
                print(f"    password (raw): {password[:20] if password else None}...")
                print(f"    password (decrypted): {decrypted_password[:3] if decrypted_password else None}***")
                
                # 创建 Airflow SDK Connection 对象
                sdk_conn = SdkConnection(
                    conn_id=conn_id,
                    conn_type=conn_type or 'mysql',
                    host=host,
                    port=port,
                    schema=schema,
                    login=login,
                    password=decrypted_password,
                    extra=extra or '{}',
                )
                connections[conn_id] = sdk_conn
                print(f"  ✓ 已加载 Connection: {conn_id}")
                
    except Exception as e:
        print(f"警告: 无法读取 metastore: {e}")
    
    return connections


# 从 metastore 加载 Connections
CONNECTIONS_CACHE = setup_connections_from_metastore()


def patch_get_connection():
    """
    Patch Airflow SDK 的 _get_connection 函数
    让它从缓存中获取 Connection，而不是从 execution context
    """
    from airflow.sdk.definitions.connection import Connection as SdkConnection
    import airflow.sdk.execution_time.context as ctx_module
    
    original_get_connection = ctx_module._get_connection
    
    def patched_get_connection(conn_id: str):
        # 先从缓存中查找
        if conn_id in CONNECTIONS_CACHE:
            return CONNECTIONS_CACHE[conn_id]
        # 回退到原始方法
        return original_get_connection(conn_id)
    
    ctx_module._get_connection = patched_get_connection
    print("已 patch _get_connection 函数")


# Patch Connection 获取方法
patch_get_connection()


def create_mock_context(
    logical_date: datetime = None,
    dag_id: str = 'test_dag',
    task_id: str = 'test_task',
    run_id: str = 'manual__2024-01-01T00:00:00+00:00',
) -> dict:
    """
    创建模拟的 Airflow Context
    
    :param logical_date: 逻辑执行时间，默认当前时间
    :param dag_id: DAG ID
    :param task_id: Task ID
    :param run_id: Run ID
    :return: 模拟的 context 字典
    """
    if logical_date is None:
        logical_date = datetime.now(timezone.utc)
    
    # Mock DAG
    mock_dag = Mock()
    mock_dag.dag_id = dag_id
    mock_dag.fileloc = os.path.join(PROJECT_ROOT, 'dags', 'test_etl', 'job_city_stats_etl.py')
    
    # Mock TaskInstance
    mock_ti = Mock()
    mock_ti.task_id = task_id
    mock_ti.dag_id = dag_id
    mock_ti.run_id = run_id
    mock_ti.xcom_push = Mock()
    mock_ti.xcom_pull = Mock(return_value=None)
    
    return {
        'dag': mock_dag,
        'task_instance': mock_ti,
        'ti': mock_ti,
        'logical_date': logical_date,
        'execution_date': logical_date,  # 兼容旧版本
        'ds': logical_date.strftime('%Y-%m-%d'),
        'ds_nodash': logical_date.strftime('%Y%m%d'),
        'run_id': run_id,
        'dag_run': Mock(run_id=run_id),
        'params': {},
    }


def mock_airflow_connection(conn_id: str, conn_type: str, host: str, port: int, 
                            schema: str, login: str, password: str):
    """
    创建模拟的 Airflow Connection
    """
    mock_conn = Mock()
    mock_conn.conn_id = conn_id
    mock_conn.conn_type = conn_type
    mock_conn.host = host
    mock_conn.port = port
    mock_conn.schema = schema
    mock_conn.login = login
    mock_conn.password = password
    mock_conn.extra = '{}'
    return mock_conn


# ============================================================
# 调试示例 1: 使用真实 Connection 调试 aggregate_job_stats
# ============================================================
def debug_aggregate_job_stats():
    """
    调试 aggregate_job_stats 函数
    使用 Airflow UI 配置的 Connection，实际写入数据库
    """
    print("=" * 60)
    print("调试: aggregate_job_stats（真实数据库）")
    print("=" * 60)
    
    # 导入 DAG 中的函数
    from test_etl.job_city_stats_etl import aggregate_job_stats, SOURCE_CONN_ID
    
    # 创建 context
    context = create_mock_context(
        logical_date=datetime(2024, 1, 15, tzinfo=timezone.utc),
        dag_id='job_city_stats_etl',
        task_id='aggregate_job_stats',
    )
    
    print(f"使用 Connection: {SOURCE_CONN_ID}")

    print(f"逻辑日期: {context['logical_date']}")
    
    # 直接调用函数（使用 UI 配置的 Connection，实际写入）
    aggregate_job_stats(**context)
    
    print("执行完成！")


# ============================================================
# 调试示例 2: 调试 DataxOperator（仅填充配置，不执行）
# ============================================================
def debug_datax_operator():
    """
    调试 DataxOperator - 查看生成的 DataX 配置
    使用 UI 配置的 Connection 填充参数，但不真正执行 DataX
    """
    print("=" * 60)
    print("调试: DataxOperator（查看生成配置）")
    print("=" * 60)
    
    import json
    from operators.datax_operator import DataxOperator
    
    # 创建 context
    context = create_mock_context(
        dag_id='job_city_stats_etl',
        task_id='run_datax_sync',
    )
    
    # 创建 Operator 实例
    operator = DataxOperator(
        task_id='run_datax_sync',
        json_config='job_city_stats_sync.json',
    )
    
    # 获取 DAG 文件目录
    dag_dir = os.path.dirname(context['dag'].fileloc)
    
    # 加载并填充配置（使用真实 Connection）
    config_content = operator._load_config(dag_dir)
    filled_config = operator._fill_connection_params(config_content)
    
    print("\n生成的 DataX 配置（已填充连接参数）:")
    print(json.dumps(json.loads(filled_config), indent=2, ensure_ascii=False))
    
    print("\n如需真正执行 DataX，请使用 debug_datax_real()")


# ============================================================
# 调试示例 3: 真正执行 DataX 同步
# ============================================================
def debug_datax_real():
    """
    真正执行 DataX 同步任务
    使用 UI 配置的 Connection，实际执行数据同步
    
    注意：需要本地安装 DataX，或在容器内运行
    """
    print("=" * 60)
    print("调试: DataxOperator（真实执行）")
    print("=" * 60)
    
    from operators.datax_operator import DataxOperator
    
    # 检查 DATAX_HOME
    datax_home = os.environ.get('DATAX_HOME', '/opt/datax')
    if not os.path.exists(datax_home):
        print(f"错误: DATAX_HOME={datax_home} 不存在")
        print("请设置正确的 DATAX_HOME 环境变量，或在容器内运行")
        return
    
    # 创建 context
    context = create_mock_context(
        dag_id='job_city_stats_etl',
        task_id='run_datax_sync',
    )
    
    # 创建 Operator 实例
    operator = DataxOperator(
        task_id='run_datax_sync',
        json_config='job_city_stats_sync.json',
    )
    
    print(f"DATAX_HOME: {datax_home}")
    print("开始执行 DataX...")
    
    # 真正执行
    result = operator.execute(context)
    print(f"执行结果: {result}")


# ============================================================
# 调试示例 4: Mock 模式（不连接真实数据库）
# ============================================================
def debug_mock_mode():
    """
    Mock 模式调试，不连接真实数据库
    用于测试代码逻辑
    """
    print("=" * 60)
    print("调试: Mock 模式")
    print("=" * 60)
    
    from test_etl.job_city_stats_etl import aggregate_job_stats
    
    context = create_mock_context(
        logical_date=datetime(2024, 1, 15, tzinfo=timezone.utc),
        dag_id='job_city_stats_etl',
        task_id='aggregate_job_stats',
    )
    
    # Mock MySqlHook
    with patch('test_etl.job_city_stats_etl.MySqlHook') as MockHook:
        mock_hook = Mock()
        MockHook.return_value = mock_hook
        mock_hook.get_first.return_value = (10, 1000)
        
        aggregate_job_stats(**context)
        
        print(f"run() 调用次数: {mock_hook.run.call_count}")
        print(f"执行的 SQL: {mock_hook.run.call_args}")


# ============================================================
# 主入口
# ============================================================
if __name__ == '__main__':
    import argparse
    
    parser = argparse.ArgumentParser(description='调试 DAG 任务')
    parser.add_argument(
        'task', 
        nargs='?',
        choices=['aggregate', 'datax', 'datax_real', 'mock'],
        default='aggregate',
        help='要调试的任务: aggregate(真实写入), datax(查看配置), datax_real(执行同步), mock(模拟)'
    )
    
    args = parser.parse_args()
    
    print(f"\n{'='*60}")
    print(f"Airflow Metastore: {os.environ.get('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN', '未配置')[:50]}...")
    print(f"{'='*60}\n")
    
    if args.task == 'aggregate':
        debug_aggregate_job_stats()
    elif args.task == 'datax':
        debug_datax_operator()
    elif args.task == 'datax_real':
        debug_datax_real()
    elif args.task == 'mock':
        debug_mock_mode()
