# pd-etl

基于 Apache Airflow 3.1.6 的 ETL 项目，支持 MySQL 8.0 到阿里云 ADB 3.0 的数据同步。

## 项目特性

- 🚀 使用 **Apache Airflow 3.1.6** 最新稳定版本
- 🐍 基于 **Python 3.12**
- 📦 使用 **uv** 进行包管理（快速、现代化）
- 🔄 集成 **DataX** 用于高效数据抽取和加载
- 🐳 完整的 **Docker** 支持
- 🗄️ 支持 **MySQL 8.0** 到 **阿里云 ADB 3.0** 数据同步
- 🔌 使用外部 MySQL 实例存储 Airflow 元数据

## 项目结构

```
pd-etl/
├── dags/                   # Airflow DAG 定义
│   └── example_etl_dag.py  # 示例 ETL DAG
├── plugins/                # Airflow 自定义插件
├── datax/                  # DataX 配置
│   ├── job/                # DataX 任务配置文件
│   │   └── example_mysql_to_adb.json
│   └── conf/               # DataX 自定义配置
├── data/                   # 数据目录
│   ├── raw/                # 原始数据
│   ├── processed/          # 处理后的数据
│   └── staging/            # 临时数据
├── logs/                   # Airflow 日志
├── tests/                  # 测试文件
├── config/                 # 配置文件
├── pyproject.toml          # Python 项目配置（uv）
├── .env.example            # 环境变量示例
├── Dockerfile              # Docker 镜像定义
└── docker-compose.yml      # Docker Compose 配置
```

## 快速开始

### 前置要求

- Docker 和 Docker Compose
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
# - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN : Airflow 元数据库连接
# - MYSQL_SOURCE_*                       : ETL 源库配置
# - ADB_TARGET_*                         : 阿里云 ADB 目标库配置
```

示例 `.env` 配置：

```bash
# Airflow 元数据库（你的外部 MySQL）
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=mysql+pymysql://airflow:your_password@your-mysql-host:3306/airflow

# ETL 源库配置
MYSQL_SOURCE_HOST=your-source-mysql-host
MYSQL_SOURCE_PORT=3306
MYSQL_SOURCE_DATABASE=source_db
MYSQL_SOURCE_USER=source_user
MYSQL_SOURCE_PASSWORD=source_password

# ADB 目标库配置
ADB_TARGET_HOST=your-adb-instance.ads.aliyuncs.com
ADB_TARGET_PORT=3306
ADB_TARGET_DATABASE=target_db
ADB_TARGET_USER=adb_user
ADB_TARGET_PASSWORD=adb_password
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

### 5. 配置 Airflow 连接

在 Airflow Web UI 中配置 ETL 数据库连接：

**MySQL 源库连接 (mysql_source):**
- Conn Id: `mysql_source`
- Conn Type: MySQL
- Host: 你的 MySQL 源库主机地址
- Schema: 源数据库名
- Login: 用户名
- Password: 密码
- Port: 3306

**ADB 目标库连接 (adb_target):**
- Conn Id: `adb_target`
- Conn Type: MySQL
- Host: 你的 ADB 实例地址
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
pytest
```

## 使用 DataX

### DataX 配置文件

DataX 配置文件位于 `datax/job/` 目录下。示例配置见 `example_mysql_to_adb.json`。

### 手动执行 DataX 任务

```bash
# 在 Docker 容器中执行
docker-compose exec airflow-api-server python /opt/datax/bin/datax.py /opt/airflow/datax/job/example_mysql_to_adb.json
```

### 在 Airflow DAG 中使用 DataX

参考 `dags/example_etl_dag.py` 中的示例，使用 BashOperator 调用 DataX：

```python
run_datax = BashOperator(
    task_id='run_datax_sync',
    bash_command='python ${DATAX_HOME}/bin/datax.py /opt/airflow/datax/job/your_config.json',
)
```

## 示例 DAG 说明

`example_etl_dag.py` 演示了完整的 ETL 流程：

1. **generate_datax_config** - 动态生成 DataX 配置文件
2. **run_datax_sync** - 执行 DataX 数据同步
3. **validate_data** - 验证数据同步结果

任务依赖关系: `generate_datax_config >> run_datax_sync >> validate_data`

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
docker-compose exec airflow-api-server airflow tasks test example_mysql_to_adb_etl generate_datax_config 2024-01-01
```

## 技术栈

- **调度框架**: Apache Airflow 3.1.6
- **数据同步**: DataX
- **包管理**: uv
- **Python 版本**: 3.12
- **容器化**: Docker + Docker Compose
- **源数据库**: MySQL 8.0
- **目标数据库**: 阿里云 ADB 3.0
- **数据处理**: Pandas, NumPy

## 注意事项

1. **外部 MySQL**: 需要自行准备 MySQL 8.0 实例用于 Airflow 元数据存储
2. **网络连通**: 确保 Docker 容器能访问你的外部 MySQL、源库和目标库
3. **ADB 兼容性**: ADB 3.0 兼容 MySQL 协议，可使用 MySQL 连接器
4. **DataX 配置**: 根据实际表结构修改 DataX 配置文件
5. **性能调优**: 可通过调整 DataX 的 `channel` 参数优化性能
6. **安全**: 生产环境请修改默认密码和 Fernet Key

## 下一步

1. 创建外部 MySQL 数据库用于 Airflow 元数据
2. 修改 `.env` 文件中的数据库连接信息
3. 根据实际需求编写自己的 DAG
4. 配置 DataX 任务文件
5. 在 Airflow UI 中启用并测试 DAG

## 许可证

MIT
