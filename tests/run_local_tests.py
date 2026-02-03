#!/usr/bin/env python3
"""
本地测试运行脚本

在没有完整 Airflow 环境的情况下，运行基础测试

使用方法:
    python tests/run_local_tests.py
"""
import os
import sys
import json
from pathlib import Path

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))


def print_header(title):
    """打印标题"""
    print("\n" + "=" * 60)
    print(f" {title}")
    print("=" * 60)


def test_environment_setup():
    """测试环境配置"""
    print_header("1. 环境配置检查")

    # 检查 .env 文件
    env_file = project_root / ".env"
    if env_file.exists():
        print("✓ .env 文件存在")
    else:
        print("✗ .env 文件不存在（请从 .env.example 复制并配置）")

    # 检查必要的目录
    dirs_to_check = ['dags', 'datax/job', 'tests', 'data/raw', 'data/processed', 'data/staging']
    for dir_path in dirs_to_check:
        full_path = project_root / dir_path
        if full_path.exists():
            print(f"✓ {dir_path}/ 目录存在")
        else:
            print(f"✗ {dir_path}/ 目录不存在")

    # 检查 DAG 文件
    dag_file = project_root / "dags" / "example_etl_dag.py"
    if dag_file.exists():
        print("✓ DAG 文件存在")
    else:
        print("✗ DAG 文件不存在")


def test_dag_import():
    """测试 DAG 导入"""
    print_header("2. DAG 模块导入测试")

    try:
        # 设置测试环境变量
        os.environ.update({
            'MYSQL_SOURCE_HOST': 'localhost',
            'MYSQL_SOURCE_PORT': '3306',
            'MYSQL_SOURCE_DATABASE': 'test_db',
            'MYSQL_SOURCE_USER': 'test_user',
            'MYSQL_SOURCE_PASSWORD': 'test_pass',
            'ADB_TARGET_HOST': 'localhost',
            'ADB_TARGET_PORT': '3306',
            'ADB_TARGET_DATABASE': 'test_db',
            'ADB_TARGET_USER': 'test_user',
            'ADB_TARGET_PASSWORD': 'test_pass',
            'DATAX_HOME': '/opt/datax',
        })

        from dags import example_etl_dag

        print("✓ DAG 模块导入成功")
        print(f"✓ 导入的函数: {dir(example_etl_dag)}")

        # 检查必要的函数
        required_funcs = ['generate_datax_config', 'validate_data']
        for func_name in required_funcs:
            if hasattr(example_etl_dag, func_name):
                print(f"✓ 函数 {func_name} 存在")
            else:
                print(f"✗ 函数 {func_name} 不存在")

    except ImportError as e:
        print(f"✗ DAG 导入失败: {e}")
        print("  提示: 可能需要先安装依赖：uv pip install -e '.[dev]'")
    except Exception as e:
        print(f"✗ 其他错误: {e}")


def test_config_generation():
    """测试配置生成"""
    print_header("3. DataX 配置生成测试")

    try:
        from dags.example_etl_dag import generate_datax_config

        # 创建临时测试目录
        test_output_dir = project_root / "data" / "test_output"
        test_output_dir.mkdir(parents=True, exist_ok=True)

        # 模拟上下文
        result = generate_datax_config()

        if isinstance(result, str):
            print(f"✓ 配置生成成功，返回路径: {result}")
        else:
            print(f"✗ 配置生成返回类型错误: {type(result)}")

    except Exception as e:
        print(f"✗ 配置生成失败: {e}")


def test_datax_config_structure():
    """测试 DataX 配置文件结构"""
    print_header("4. DataX 配置文件结构测试")

    datax_job_dir = project_root / "datax" / "job"
    example_config = datax_job_dir / "example_mysql_to_adb.json"

    if not example_config.exists():
        print(f"✗ 示例配置文件不存在: {example_config}")
        return

    try:
        with open(example_config, 'r') as f:
            config = json.load(f)

        print("✓ 配置文件 JSON 格式正确")

        # 检查必要结构
        if 'job' in config:
            print("✓ 包含 'job' 节点")
        else:
            print("✗ 缺少 'job' 节点")

        if 'content' in config.get('job', {}):
            print("✓ 包含 'content' 节点")
        else:
            print("✗ 缺少 'content' 节点")

        # 检查 reader 和 writer
        content = config.get('job', {}).get('content', [])
        if content:
            item = content[0]
            if 'reader' in item:
                print("✓ 包含 'reader' 配置")
            if 'writer' in item:
                print("✓ 包含 'writer' 配置")

    except json.JSONDecodeError as e:
        print(f"✗ JSON 格式错误: {e}")
    except Exception as e:
        print(f"✗ 读取配置文件失败: {e}")


def test_pyproject_toml():
    """测试 pyproject.toml 配置"""
    print_header("5. 项目配置检查")

    try:
        import tomli
    except ImportError:
        try:
            import tomllib as tomli
        except ImportError:
            print("✗ 无法读取 TOML 文件（需要 tomli 或 Python 3.11+）")
            return

    pyproject_path = project_root / "pyproject.toml"

    try:
        with open(pyproject_path, 'rb') as f:
            config = tomli.load(f)

        print("✓ pyproject.toml 格式正确")

        # 检查项目名称
        project_name = config.get('project', {}).get('name')
        print(f"✓ 项目名称: {project_name}")

        # 检查 Airflow 版本
        dependencies = config.get('project', {}).get('dependencies', [])
        airflow_deps = [dep for dep in dependencies if 'apache-airflow' in dep and not 'providers' in dep]
        if airflow_deps:
            print(f"✓ Airflow 依赖: {airflow_deps[0]}")

        # 检查 Python 版本
        requires_python = config.get('project', {}).get('requires-python')
        print(f"✓ Python 要求: {requires_python}")

    except Exception as e:
        print(f"✗ 读取 pyproject.toml 失败: {e}")


def main():
    """主测试函数"""
    print("\n")
    print("╔════════════════════════════════════════════════════════════╗")
    print("║           PD-ETL 本地测试脚本                                ║")
    print("╚════════════════════════════════════════════════════════════╝")

    test_environment_setup()
    test_dag_import()
    test_config_generation()
    test_datax_config_structure()
    test_pyproject_toml()

    print_header("测试完成")
    print("\n提示:")
    print("  - 如果所有测试通过，可以尝试运行: pytest tests/")
    print("  - 如果导入失败，请先安装依赖: uv pip install -e '.[dev]'")
    print("  - 完整测试需要 Airflow 环境，建议在 Docker 容器中运行\n")


if __name__ == '__main__':
    main()
