# pd-etl

基于 Apache Airflow 3.1.6 的 ETL 项目，支持 MySQL 数据同步和 DataX 集成。

## 项目特性

- 🚀 使用 **Apache Airflow 3.1.6** 最新稳定版本
- 🐍 基于 **Python 3.12**
- 📦 使用 **uv** 进行包管理（快速、现代化）
- 🔄 集成 **DataX** 用于高效数据抽取和加载
- 🐳 完整的 **Docker** 支持
- 🗄️ 支持 **MySQL** 数据同步（MySQL → MySQL）
- 🔌 使用外部 MySQL 实例存储 Airflow 元数据
- 🚀 支持阾里云 CI/CD 自动部署

## 项目结构

```
pd-etl/
├── dags/                      # Airflow DAG 定义
│   ├── operators/             # 自定义 Operators
│   │   ├── __init__.py
│   │   └── datax_operator.py  # DataX Operator（支持 connId 自动填充）
│   └── test_etl/              # 业务 DAG
│       ├── job_city_stats_etl.py       # 城市统计 ETL
│       └── job_city_stats_sync.json    # DataX 配置
├── tests/                     # 测试文件
│   ├── debug_dag.py           # DAG 本地调试脚本
│   └── conftest.py            # Pytest 配置
├── logs/                      # Airflow 日志
├── config/                    # 配置文件
├── docs/                      # 文档
│   └── DEPLOYMENT.md         # 部署指南
├── pyproject.toml             # Python 项目配置
├── .env.example               # 环境变量示例
├── .aliyun-ci.yml             # 阾里云 CI/CD 配置
├── Dockerfile                 # Docker 镜像定义
└── docker-compose.yml         # Docker Compose 配置
```

## 快速开始

### 前置要求

- Docker 20.10+ 和 Docker Compose 2.0+
- **外部 MySQL 8.0 实例**（用于 Airflow 元数据库）
- Python 3.12（本地开发）
- uv 包管理器（本地开发）

### 1. 准备 Airflow 元数据库

在你的 MySQL 实例中创建 Airflow 数据库和用户：

```sql
CREATE DATABASE airflow CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'airflow'@'%' IDENTIFIED BY 'your_password';
GRANT ALL PRIVILEGES ON airflow.* TO 'airflow'@'%';
FLUSH PRIVILEGES;
```

### 2. 克隆项目并配置环境变量

```bash
# 复制环境变量示例文件
cp .env.example .env

# 编辑 .env 文件，配置数据库连接信息
# 必须配置项：
# - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN  : Airflow 元数据库连接
# - AIRFLOW__CORE__FERNET_KEY            : 加密密钥
# - AIRFLOW__API__SECRET_KEY             : API 密钥
```

示例 `.env` 配置：

```bash
# Airflow 元数据库（你的外部 MySQL）
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=mysql+pymysql://airflow:your_password@your-mysql-host:3306/airflow

# Airflow 安全密钥（生产环境必须修改）
AIRFLOW__CORE__FERNET_KEY=p-X_8_X_8X_8X8X8X8X8X8X8X8X8X8X8X8X8X8X8X8X8X8=
AIRFLOW__API__SECRET_KEY=4f86782096789678967896789678967896789678967896789678967896789678
```

### 3. 使用 Docker Compose 启动

```bash
# 构建并启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps

# 查看日志
docker-compose logs -f
```

### 4. 访问 Airflow Web UI

打开浏览器访问: http://localhost:8080

默认登录凭证：
- 用户名: `admin`
- 密码: `admin`

### 5. 配置 Airflow Connections

在 Airflow Web UI 中配置数据库连接（**Admin > Connections**）：

**rds-mysql（源数据库）**
- Conn Id: `rds-mysql`
- Conn Type: MySQL
- Host: 你的 MySQL 源库主机地址
- Schema: 源数据库名
- Login: 用户名
- Password: 密码
- Port: 3306

**test-db（目标数据库）**
- Conn Id: `test-db`
- Conn Type: MySQL
- Host: 你的 MySQL 目标库主机地址
- Schema: 目标数据库名
- Login: 用户名
- Password: 密码
- Port: 3306

## 本地开发

### 安装 uv

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### 安装依赖

```bash
# 创建虚拟环境并安装依赖
uv venv
source .venv/bin/activate  # Linux/Mac
# 或
.venv\Scripts\activate     # Windows

# 安装项目依赖
uv pip install -e ".[dev]"
```

### 运行测试

```bash
# 运行所有测试
pytest

# 本地调试 DAG（不依赖 Docker）
python tests/debug_dag.py aggregate  # 测试聚合函数
python tests/debug_dag.py datax      # 测试 DataX 配置
python tests/debug_dag.py mock       # Mock 模式
```

## 使用 DataX

### DataxOperator （推荐）

项目封装了 `DataxOperator`，支持通过 `connId` 自动填充连接参数：

```python
from operators.datax_operator import DataxOperator

# DataX 配置文件（相对路径）
run_datax = DataxOperator(
    task_id='run_datax_sync',
    json_config='job_city_stats_sync.json',  # 与 DAG 同目录
)
```

### DataX 配置文件

JSON 配置中使用 `connId` 字段，自动从 Airflow Connection 填充：

```json
{
  "job": {
    "content": [{
      "reader": {
        "name": "mysqlreader",
        "parameter": {
          "connId": "rds-mysql",
          "column": ["*"],
          "connection": [{"table": ["jobs"]}]
        }
      },
      "writer": {
        "name": "mysqlwriter",
        "parameter": {
          "connId": "test-db",
          "column": ["*"],
          "connection": [{"table": ["jobs"]}]
        }
      }
    }]
  }
}
```

## 示例 DAG 说明

`test_etl/job_city_stats_etl.py` 演示了完整的 ETL 流程：

1. **aggregate_job_stats** - 从源表聚合统计数据，写入中间表
2. **run_datax_sync** - 使用 DataxOperator 将中间表同步到目标库

任务依赖关系: `aggregate_job_stats >> run_datax_sync`

## 常用命令

```bash
# 启动服务
docker-compose up -d

# 停止服务
docker-compose down

# 查看日志
docker-compose logs -f airflow-api-server
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-dag-processor

# 重建镜像
docker-compose build --no-cache

# 进入容器
docker-compose exec airflow-api-server bash

# 执行 Airflow 命令
docker-compose exec airflow-api-server airflow dags list
docker-compose exec airflow-api-server airflow dags trigger job_city_stats_etl
```

## 技术栈

- **调度框架**: Apache Airflow 3.1.6
- **数据同步**: DataX
- **包管理**: uv
- **Python 版本**: 3.12
- **容器化**: Docker + Docker Compose
- **数据库**: MySQL 8.0
- **数据处理**: Pandas, NumPy

## CI/CD

项目支持阾里云 Flow 自动部署，配置文件：`.aliyun-ci.yml`

- 智能检测文件变更，按需构建镜像
- 修改 DAG/Operator 只同步文件，无需重启
- 首次部署自动初始化目录和配置

详见: [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)

## 注意事项

1. **外部 MySQL**: 需要自行准备 MySQL 8.0 实例用于 Airflow 元数据存储
2. **网络连通**: 确保 Docker 容器能访问你的外部 MySQL、源库和目标库
3. **DataX 配置**: 根据实际表结构修改 DataX 配置文件
4. **性能调优**: 可通过调整 DataX 的 `channel` 参数优化性能
5. **安全**: 生产环境请修改默认密码和 Fernet Key
6. **示例 DAG**: 首次启动后建议批量删除示例 DAG（参考文档）

## 下一步

1. 创建外部 MySQL 数据库用于 Airflow 元数据
2. 修改 `.env` 文件中的数据库连接信息
3. 根据实际需求编写自己的 DAG
4. 配置 DataX 任务文件
5. 在 Airflow UI 中启用并测试 DAG

## 许可证

MIT
