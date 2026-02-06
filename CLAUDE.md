# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目概述

这是一个基于 Apache Airflow 3.1.6 的 ETL 项目，用于 MySQL 8.0 到阿里云 ADB 3.0 的数据同步。项目使用 DataX 作为数据同步引擎，所有组件通过 Docker Compose 编排。

**重要**：项目使用 Python 3.12（因 FAB Provider 不支持 Python 3.13）。

## 常用命令

### Docker 操作
```bash
# 启动所有服务
docker-compose up -d

# 停止服务
docker-compose down

# 查看服务状态
docker-compose ps

# 查看日志
docker-compose logs -f airflow-api-server
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-dag-processor

# 重建镜像（无缓存）
docker-compose build --no-cache

# 进入容器
docker-compose exec airflow-api-server bash
```

### Airflow 操作
```bash
# 列出所有 DAG
docker-compose exec airflow-api-server airflow dags list

# 测试单个任务
docker-compose exec airflow-api-server airflow tasks test example_mysql_to_adb_etl generate_datax_config 2024-01-01

# 暂停/恢复 DAG
docker-compose exec airflow-api-server airflow dags pause example_mysql_to_adb_etl
docker-compose exec airflow-api-server airflow dags unpause example_mysql_to_adb_etl
```

### DataX 操作
```bash
# 手动执行 DataX 任务
docker-compose exec airflow-api-server python /opt/datax/bin/datax.py /opt/airflow/datax/job/example_mysql_to_adb.json
```

### 本地开发

**重要**：项目使用 **uv** 作为包管理器，所有 Python 相关操作都必须通过 uv 进行。

#### 环境准备

```bash
# 1. 安装 uv（如果尚未安装）
curl -LsSf https://astral.sh/uv/install.sh | sh

# 2. 创建虚拟环境
uv venv

# 3. 激活虚拟环境
source .venv/bin/activate  # Linux/Mac
# 或
.venv\Scripts\activate     # Windows
```

#### 安装依赖

```bash
# 安装项目依赖（必须使用 uv）
uv pip install -e ".[dev]"

# 仅安装核心依赖
uv pip install -e .

# 添加单个包
uv pip install <package-name>
```

#### 运行测试

```bash
# 运行所有测试
uv run pytest

# 或使用 pytest（需先安装依赖）
pytest

# 运行特定测试文件
uv run pytest tests/test_dag_example.py -v

# 运行特定测试函数
uv run pytest tests/test_dag_example.py::TestDAGStructure::test_dag_imports -v

# 查看测试覆盖率
uv run pytest --cov=tests --cov-report=html
```

#### 代码检查

```bash
# 代码检查（ruff）
uv run ruff check .

# 自动修复
uv run ruff check --fix .

# 格式化代码
uv run ruff format .

# 检查并格式化
uv run ruff check --select I --fix .
uv run ruff format .
```

#### Python 脚本执行

```bash
# 使用 uv 运行 Python 脚本
uv run python scripts/your_script.py

# 或在激活虚拟环境后直接运行
source .venv/bin/activate
python scripts/your_script.py
```

## 架构说明

### 核心组件架构

项目采用三层数据流转架构：

```
[MySQL 源库] --> [DataX 同步引擎] --> [阿里云 ADB 目标库]
                     ↑
                  [Airflow 调度]
                     ↑
              [外部 MySQL 元数据库]
```

1. **Airflow**：负责任务调度和编排
2. **DataX**：负责实际的数据抽取和加载（ETL）
3. **外部 MySQL**：存储 Airflow 元数据（用户需自行准备）
4. **MySQL 源库**：ETL 数据抽取的来源
5. **阿里云 ADB**：作为目标数据仓库

### Docker Compose 服务

| 服务 | 命令 | 说明 |
|------|------|------|
| airflow-api-server | api-server | Airflow 3 的 API 服务器（替代原 webserver） |
| airflow-scheduler | scheduler | 任务调度器 |
| airflow-dag-processor | dag-processor | DAG 文件处理器（Airflow 3 新增独立服务） |
| airflow-init | db migrate + create user | 初始化服务 |

### DAG 典型流程

参考 `dags/example_etl_dag.py`，一个完整的 ETL DAG 通常包含三个阶段：

1. **generate_datax_config**：使用 PythonOperator 动态生成 DataX 配置文件
2. **run_datax_sync**：使用 BashOperator 调用 DataX 执行数据同步
3. **validate_data**：使用 PythonOperator 和 MySqlHook 验证数据同步结果

### Airflow 3 导入路径变化

Airflow 3 引入了新的 SDK 导入路径，旧的导入路径已弃用：

| 旧导入路径（已弃用） | 新导入路径 |
|---------------------|-----------|
| `from airflow import DAG` | `from airflow.sdk import DAG` |
| `from airflow.operators.bash import BashOperator` | `from airflow.providers.standard.operators.bash import BashOperator` |
| `from airflow.operators.python import PythonOperator` | `from airflow.providers.standard.operators.python import PythonOperator` |

在 Airflow 3.1 中，旧导入路径会显示弃用警告但仍可工作。未来版本将完全移除旧路径。

### DataX 配置结构

DataX 配置文件（JSON 格式）位于 `datax/job/` 目录：

```json
{
  "job": {
    "setting": {
      "speed": {"channel": 3},        // 并发通道数，影响性能
      "errorLimit": {"record": 0}     // 错误容忍度
    },
    "content": [{
      "reader": {
        "name": "mysqlreader",        // 源端 reader 插件
        "parameter": {...}            // 源库连接配置
      },
      "writer": {
        "name": "mysqlwriter",        // 目标端 writer 插件
        "parameter": {...}            // 目标库连接配置
      }
    }]
  }
}
```

**注意**：DataX 配置文件中的环境变量占位符（如 `${MYSQL_SOURCE_HOST}`）在 Airflow 中通过 PythonOperator 动态替换，或直接在 DAG 代码中使用 `os.getenv()` 读取。

### 环境变量配置

关键环境变量定义在 `.env` 文件：

| 分类 | 变量名 | 用途 |
|------|--------|------|
| Airflow | `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | 外部 MySQL 元数据库连接（必须配置） |
| Airflow | `AIRFLOW__CORE__FERNET_KEY` | 加密密钥（生产环境必须修改） |
| Airflow | `AIRFLOW__AUTH_MANAGER` | 认证管理器（使用 FAB） |
| 源库 | `MYSQL_SOURCE_*` | MySQL 源库连接信息 |
| 目标库 | `ADB_TARGET_*` | 阿里云 ADB 连接信息 |
| DataX | `DATAX_HOME` | DataX 安装路径（默认 `/opt/datax`） |

### Airflow 连接配置

在 Airflow Web UI 中需要配置两个数据库连接：

1. **mysql_source**：MySQL 源库连接
   - Conn Id: `mysql_source`
   - Conn Type: MySQL
   - Host: 源库地址
   - Schema: 数据库名
   - Port: 3306

2. **adb_target**：阿里云 ADB 连接
   - Conn Id: `adb_target`
   - Conn Type: MySQL（ADB 3.0 兼容 MySQL 协议）
   - Host: ADB 实例地址
   - Schema: 数据库名
   - Port: 3306

### 目录结构说明

- `dags/`：Airflow DAG 定义文件
- `datax/job/`：DataX 任务配置文件
- `datax/conf/`：DataX 自定义配置
- `plugins/`：Airflow 自定义插件
- `data/raw/`、`data/processed/`、`data/staging/`：数据文件目录
- `logs/`：Airflow 日志输出
- `config/`：项目配置文件

## 开发注意事项

1. **uv 使用**：所有 Python 相关操作（安装依赖、运行测试、执行脚本）都必须使用 `uv` 或 `uv run`
2. **Python 版本**：必须使用 Python 3.12，FAB Provider 不支持 Python 3.13
3. **外部 MySQL**：需要自行准备 MySQL 8.0 实例用于 Airflow 元数据存储
4. **ADB 兼容性**：阿里云 ADB 3.0 兼容 MySQL 协议，可使用 `mysqlwriter` 和 `mysqlreader` 插件
5. **性能调优**：通过调整 DataX 配置中的 `channel` 参数优化并发性能
6. **环境变量**：生产环境必须修改 `AIRFLOW__CORE__FERNET_KEY`
7. **XCom 使用**：DAG 任务间通过 XCom 传递数据（如配置文件路径），使用 `{{ ti.xcom_pull(...) }}` 模板
8. **错误处理**：DAG 中已配置重试机制（`retries=1, retry_delay=5min`），可根据需求调整

## ODS层的库和app_tag 对应关系
pd_core_ad_01  Safe Mkopo
pd_core_ad_02  Flash Mkopo
pd_core_ad_03  Pesa Hello
pd_core_ad_04  Pesa Rahisi 
