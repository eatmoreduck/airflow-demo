"""
Pytest 配置和共享 fixtures
"""
import os
import sys
import pytest
from unittest.mock import Mock, patch

# 添加项目根目录到 Python 路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))


@pytest.fixture
def mock_env_vars():
    """模拟环境变量"""
    env_vars = {
        'MYSQL_SOURCE_HOST': 'localhost',
        'MYSQL_SOURCE_PORT': '3306',
        'MYSQL_SOURCE_DATABASE': 'test_source_db',
        'MYSQL_SOURCE_USER': 'test_user',
        'MYSQL_SOURCE_PASSWORD': 'test_password',
        'ADB_TARGET_HOST': 'localhost',
        'ADB_TARGET_PORT': '3306',
        'ADB_TARGET_DATABASE': 'test_target_db',
        'ADB_TARGET_USER': 'test_user',
        'ADB_TARGET_PASSWORD': 'test_password',
        'DATAX_HOME': '/opt/datax',
    }
    with patch.dict(os.environ, env_vars):
        yield env_vars


@pytest.fixture
def mock_mysql_hook():
    """模拟 MySqlHook"""
    with patch('airflow.providers.mysql.hooks.mysql.MySqlHook') as mock:
        mock_hook = Mock()
        mock.return_value = mock_hook
        # 模拟查询结果
        mock_hook.get_first.return_value = [100]
        yield mock_hook


@pytest.fixture
def mock_dag_context():
    """模拟 DAG 上下文"""
    with patch('airflow.sdk.DAG') as mock_dag:
        mock_dag_instance = Mock()
        mock_dag.return_value = mock_dag_instance
        yield mock_dag_instance
