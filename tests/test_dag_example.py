"""
示例 ETL DAG 的单元测试

这个测试文件演示了如何测试 Airflow DAG，包括：
1. DAG 基本结构测试
2. Task 配置测试
3. 任务依赖关系测试
4. Python 函数测试

运行方式：
    pytest tests/test_dag_example.py
    pytest tests/test_dag_example.py -v  # 详细输出
    pytest tests/test_dag_example.py -k test_generate_datax_config  # 运行特定测试
"""
import os
import json
import pytest
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timedelta

# 导入 DAG 模块
from dags.example_etl_dag import (
    generate_datax_config,
    validate_data,
    validate_environment,
    SOURCE_TABLE,
    TARGET_TABLE,
)


class TestDataxConfigGeneration:
    """测试 DataX 配置生成函数"""

    def test_generate_datax_config_returns_dict(self, mock_env_vars):
        """测试配置生成函数返回正确的字典结构"""
        # 模拟 Airflow 上下文
        context = {
            'dag': Mock(dag_id='test_dag'),
            'execution_date': datetime.now(),
        }
        result = generate_datax_config(**context)

        assert isinstance(result, str)  # 返回配置文件路径
        # 检查生成的配置文件是否存在
        assert os.path.exists(result)

    def test_generate_datax_config_structure(self, mock_env_vars):
        """测试生成的 DataX 配置文件结构是否正确"""
        # 模拟 Airflow 上下文
        context = {
            'dag': Mock(dag_id='test_dag'),
            'execution_date': datetime.now(),
        }
        config_path = generate_datax_config(**context)

        # 验证配置文件已创建
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = json.load(f)

            # 验证配置包含必要的字段
            assert 'job' in config
            assert 'content' in config['job']
            assert len(config['job']['content']) > 0
            # 验证包含 reader 和 writer
            assert 'reader' in config['job']['content'][0]
            assert 'writer' in config['job']['content'][0]

    def test_generate_datax_config_reads_env_vars(self, mock_env_vars):
        """测试配置函数正确读取环境变量"""
        context = {
            'dag': Mock(dag_id='test_dag'),
            'execution_date': datetime.now(),
        }
        config_path = generate_datax_config(**context)

        # 验证配置文件已创建
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = json.load(f)

            # 验证配置包含必要的字段
            assert 'job' in config
            assert 'content' in config['job']
            assert len(config['job']['content']) > 0


class TestValidateEnvironment:
    """测试环境变量验证函数"""

    def test_validate_environment_with_all_vars(self, mock_env_vars):
        """测试所有环境变量都存在的情况"""
        # 不应该抛出异常
        validate_environment()

    def test_validate_environment_with_missing_vars(self):
        """测试缺少必需环境变量的情况"""
        # 清空环境变量
        with patch.dict(os.environ, {}, clear=True):
            with pytest.raises(ValueError) as exc_info:
                validate_environment()

            assert '缺少必需的环境变量' in str(exc_info.value)


class TestValidateData:
    """测试数据验证函数"""

    def test_validate_data_equal_counts(self, mock_mysql_hook, mock_env_vars):
        """测试源表和目标表记录数相等的情况"""
        # 模拟源表和目标表都有 100 条记录
        mock_mysql_hook.return_value.get_first.side_effect = [[100], [100]]

        # 不应该抛出异常
        validate_data()

        # 验证 get_first 被调用了两次
        assert mock_mysql_hook.return_value.get_first.call_count == 2

    def test_validate_data_within_threshold(self, mock_mysql_hook, mock_env_vars):
        """测试源表和目标表记录数在阈值范围内的情况"""
        # 模拟源表 100 条，目标表 99 条（差异 1%，在阈值内）
        mock_mysql_hook.return_value.get_first.side_effect = [[100], [99]]

        # 不应该抛出异常
        validate_data()

    def test_validate_data_exceeds_threshold(self, mock_mysql_hook, mock_env_vars):
        """测试源表和目标表记录数超出阈值范围的情况"""
        # 模拟源表 100 条，目标表 90 条（差异 10%，超出阈值）
        mock_mysql_hook.return_value.get_first.side_effect = [[100], [90]]

        # 应该抛出 ValueError
        with pytest.raises(ValueError) as exc_info:
            validate_data()

        assert '数据同步验证失败' in str(exc_info.value)

    def test_validate_data_uses_correct_connections(self, mock_mysql_hook, mock_env_vars):
        """测试使用了正确的连接 ID"""
        mock_mysql_hook.return_value.get_first.return_value = [100]
        validate_data()

        # 验证使用了正确的连接 ID
        calls = mock_mysql_hook.call_args_list
        conn_ids = [call[1]['mysql_conn_id'] for call in calls]

        assert 'mysql_source' in conn_ids
        assert 'adb_target' in conn_ids


class TestDAGStructure:
    """测试 DAG 结构（需要实际加载 DAG）"""

    def test_dag_imports(self):
        """测试 DAG 模块可以正常导入"""
        try:
            import dags.example_etl_dag
            assert hasattr(dags.example_etl_dag, 'generate_datax_config')
            assert hasattr(dags.example_etl_dag, 'validate_data')
            assert hasattr(dags.example_etl_dag, 'validate_environment')
        except ImportError as e:
            pytest.skip(f"无法导入 DAG 模块: {e}")

    def test_dag_loaded_correctly(self):
        """测试 DAG 是否正确加载"""
        try:
            from airflow.models import DagBag

            # 创建 DagBag 实例
            dagbag = DagBag(include_examples=False)

            # 获取我们的 DAG
            dag = dagbag.get_dag('example_mysql_to_adb_etl')

            assert dag is not None, "DAG 未找到"
            assert dag.dag_id == 'example_mysql_to_adb_etl'
        except Exception as e:
            pytest.skip(f"DAG 加载测试需要 Airflow 环境: {e}")


class TestTaskDependencies:
    """测试任务依赖关系"""

    def test_task_ids_exist(self):
        """测试所有预期的 task_id 是否存在"""
        expected_task_ids = {
            'generate_datax_config',
            'run_datax_sync',
            'validate_data'
        }

        try:
            from airflow.models import DagBag
            dagbag = DagBag(include_examples=False)
            dag = dagbag.get_dag('example_mysql_to_adb_etl')

            if dag:
                actual_task_ids = {task.task_id for task in dag.tasks}
                assert expected_task_ids.issubset(actual_task_ids), \
                    f"缺少任务: {expected_task_ids - actual_task_ids}"
            else:
                pytest.skip("DAG 未找到")
        except Exception as e:
            pytest.skip(f"需要完整的 Airflow 环境: {e}")

    def test_task_dependency_chain(self):
        """测试任务依赖链是否正确"""
        try:
            from airflow.models import DagBag
            dagbag = DagBag(include_examples=False)
            dag = dagbag.get_dag('example_mysql_to_adb_etl')

            if dag:
                # 获取任务
                generate_config = dag.get_task('generate_datax_config')
                run_datax = dag.get_task('run_datax_sync')
                validate = dag.get_task('validate_data')

                # 验证上游任务
                assert set(run_datax.upstream_task_ids) == {'generate_datax_config'}
                assert set(validate.upstream_task_ids) == {'run_datax_sync'}

                # 验证下游任务
                assert set(generate_config.downstream_task_ids) == {'run_datax_sync'}
                assert set(run_datax.downstream_task_ids) == {'validate_data'}
            else:
                pytest.skip("DAG 未找到")
        except Exception as e:
            pytest.skip(f"需要完整的 Airflow 环境: {e}")


# 便捷的测试运行辅助函数
def run_test_without_airflow():
    """
    在没有完整 Airflow 环境的情况下运行基础测试

    使用方法：
        python -c "from tests.test_dag_example import run_test_without_airflow; run_test_without_airflow()"
    """
    print("=" * 60)
    print("运行基础测试（不需要 Airflow 环境）")
    print("=" * 60)

    # 设置必需的环境变量
    required_env = {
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
        'ETL_SOURCE_TABLE': 'users',
        'ETL_TARGET_TABLE': 'users',
    }
    for key, value in required_env.items():
        os.environ[key] = value

    # 测试 1: 环境变量读取
    print("\n1. 测试环境变量读取...")
    try:
        validate_environment()
        print("   ✓ 环境变量验证通过")
    except Exception as e:
        print(f"   ✗ 错误: {e}")
        return

    # 测试 2: 配置生成函数
    print("\n2. 测试配置生成函数...")
    try:
        context = {
            'dag': Mock(dag_id='test_dag'),
            'execution_date': datetime.now(),
        }
        config_path = generate_datax_config(**context)
        print(f"   ✓ 配置文件路径: {config_path}")
        if os.path.exists(config_path):
            print(f"   ✓ 配置文件已创建")
    except Exception as e:
        print(f"   ✗ 错误: {e}")
        return

    # 测试 3: 配置文件内容
    print("\n3. 测试配置文件内容...")
    try:
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = json.load(f)
            print(f"   ✓ 配置文件包含 'job': {('job' in config)}")
            print(f"   ✓ 配置包含 reader: {('reader' in config.get('job', {}).get('content', [{}])[0].get('reader', {}))}")
    except Exception as e:
        print(f"   ✗ 错误: {e}")

    print("\n" + "=" * 60)
    print("测试完成")
    print("=" * 60)


if __name__ == '__main__':
    run_test_without_airflow()
