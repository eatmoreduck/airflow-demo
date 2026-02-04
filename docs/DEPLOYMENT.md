# 部署指南

本文档介绍如何在不同环境下部署和运行 pd-etl 项目。

## 目录

- [前置要求](#前置要求)
- [本地开发环境](#本地开发环境)
- [Docker 部署](#docker-部署)
- [阿里云 CI/CD 自动部署](#阿里云-cicd-自动部署)
- [生产环境优化](#生产环境优化)
- [监控和告警](#监控和告警)
- [故障排查](#故障排查)

---

## 前置要求

### 必需服务

1. **外部 MySQL 8.0+** - 用于 Airflow 元数据存储
2. **MySQL 源库** - ETL 数据抽取来源
3. **MySQL 目标库** - 目标数据库（可与源库相同）

### 必需工具

- Docker 20.10+
- Docker Compose 2.0+
- Python 3.12（本地开发）
- uv（本地开发包管理器）

---

## 本地开发环境

### 1. 环境准备

```bash
# 安装 uv
curl -LsSf https://astral.sh/uv/install.sh | sh

# 创建虚拟环境
uv venv
source .venv/bin/activate

# 安装依赖
uv pip install -e ".[dev]"
```

### 2. 配置环境变量

```bash
# 复制环境变量模板
cp .env.example .env

# 编辑 .env 文件，配置以下关键项：
# - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN（外部 MySQL）
# - AIRFLOW__CORE__FERNET_KEY
# - AIRFLOW__WEBSERVER__SECRET_KEY
# - MYSQL_SOURCE_*（源库配置）
# - ADB_TARGET_*（目标库配置）
# - ETL_SOURCE_TABLE / ETL_TARGET_TABLE
```

### 3. 生成安全密钥

```bash
# 生成 Fernet Key
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 生成 Secret Key
python -c "import secrets; print(secrets.token_hex(32))"
```

### 4. 运行测试

```bash
# 运行所有测试
uv run pytest

# 运行特定测试
uv run pytest tests/test_dag_example.py -v
```

---

## Docker 部署

### 1. 首次部署

```bash
# 1. 配置环境变量
cp .env.example .env
vim .env  # 填写实际配置

# 2. 构建镜像
docker-compose build

# 3. 初始化数据库（创建表和管理员用户）
docker-compose run --rm airflow-init

# 4. 启动所有服务
docker-compose up -d

# 5. 检查服务状态
docker-compose ps

# 6. 查看日志
docker-compose logs -f
```

### 2. 访问 Airflow

- URL: `http://localhost:8080`
- 默认用户名: `admin`
- 默认密码: `admin`（首次登录后请修改）

### 3. 配置 Airflow Connections

在 Web UI 中进入 **Admin > Connections**，创建以下连接：

#### rds-mysql（源数据库）

| 字段 | 值 |
|------|----- |
| Conn Id | `rds-mysql` |
| Conn Type | MySQL |
| Host | `${MYSQL_SOURCE_HOST}` |
| Schema | `${MYSQL_SOURCE_DATABASE}` |
| Login | `${MYSQL_SOURCE_USER}` |
| Password | `${MYSQL_SOURCE_PASSWORD}` |
| Port | `3306` |

#### test-db（目标数据库）

| 字段 | 值 |
|------|----- |
| Conn Id | `test-db` |
| Conn Type | MySQL |
| Host | `${MYSQL_TARGET_HOST}` |
| Schema | `${MYSQL_TARGET_DATABASE}` |
| Login | `${MYSQL_TARGET_USER}` |
| Password | `${MYSQL_TARGET_PASSWORD}` |
| Port | `3306` |

### 4. 清理示例 DAG（可选）

如果 Airflow 显示了很多示例 DAG，批量删除：

```bash
# 进入容器
docker exec -it pd-etl-airflow-api-server-1 bash

# 批量删除示例 DAG
for dag in $(airflow dags list | grep -E 'example|tutorial' | awk '{print $1}'); do
  airflow dags delete -y $dag
done
```

### 5. 启用和测试 DAG

```bash
# 列出所有 DAG
docker-compose exec airflow-api-server airflow dags list

# 启用业务 DAG
docker-compose exec airflow-api-server airflow dags unpause job_city_stats_etl

# 手动触发测试
docker-compose exec airflow-api-server airflow dags trigger job_city_stats_etl
```

### 6. 常用运维命令

```bash
# 停止服务
docker-compose down

# 停止并删除卷（清空数据）
docker-compose down -v

# 重启服务
docker-compose restart

# 查看特定服务日志
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-api-server

# 进入容器调试
docker-compose exec airflow-api-server bash

# 重新加载 DAG
docker-compose exec airflow-dag-processor airflow dags list

# 清理旧日志
docker-compose exec airflow-api-server airflow db clean
```

---

## 阿里云 CI/CD 自动部署

项目包含阾里云 Flow 流水线配置文件：`.aliyun-ci.yml`

### 配置步骤

#### 1. 创建主机组

- 登录阾里云「云效」→「Flow」→「主机组」
- 添加部署目标服务器
- 记录主机组名称和主机名

#### 2. 配置环境变量

在阾里云 Flow 控制台配置：

| 变量名 | 说明 | 示例 |
|--------|------|------|
| `DOCKER_USERNAME` | 阾里云镜像仓库用户名 | `your-username` |
| `DOCKER_PASSWORD` | 阾里云镜像仓库密码 | `your-password` |
| `HOST_GROUP_NAME` | 主机组名称 | `pd-etl-hosts` |
| `TARGET_HOST` | 目标主机名 | `airflow-prod-01` |
| `DEPLOY_PATH` | 部署路径 | `/root/application/pd-etl` |
| `AIRFLOW_DB_CONN` | Airflow 元数据库连接 | `mysql+pymysql://...` |
| `AIRFLOW_FERNET_KEY` | Airflow Fernet 密钥 | `p-X_8_X_...` |
| `AIRFLOW_SECRET_KEY` | Airflow API Secret Key | `4f867820...` |

#### 3. 创建流水线

- 关联阾里云 CodeUp 代码仓库
- 选择 `.aliyun-ci.yml` 作为流水线配置
- 保存并运行

### 部署流程

```
代码 push → 检查文件变更 → 按需构建镜像 → 自动部署
```

**智能判断：**
- 修改 DAG/Operator → 只同步文件（无需重启）
- 修改 Dockerfile/依赖 → 重新构建镜像 + 重启服务

### 首次部署

直接 push 代码，流水线会自动：
1. 检测是否首次部署
2. 创建目录结构（`dags/`, `logs/`, `config/`, `data/`）
3. 生成 `.env` 配置文件
4. 拉取镜像并启动服务
5. 等待 Airflow 初始化完成

**首次部署后，需要手动配置 Connections（参考上文）**

### 日常更新

```bash
# 修改 DAG 文件后，直接 push
git add dags/
git commit -m "update: 更新 ETL 逻辑"
git push origin main

# 流水线自动执行：
# 1. 同步 dags/ 目录到服务器
# 2. Airflow 自动重载 DAG（30s 内生效）
```

---

## 生产环境优化

```bash
# 生产环境必须修改的安全配置
AIRFLOW__CORE__FERNET_KEY=<生成的强密钥>
AIRFLOW__WEBSERVER__SECRET_KEY=<生成的强密钥>
AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False

# 配置邮件通知（可选）
AIRFLOW__EMAIL__EMAIL_BACKEND=airflow.utils.email.send_email_smtp
AIRFLOW__SMTP__SMTP_HOST=smtp.example.com
AIRFLOW__SMTP__SMTP_PORT=587
AIRFLOW__SMTP__SMTP_USER=your_email@example.com
AIRFLOW__SMTP__SMTP_PASSWORD=your_email_password
```

### 性能调优

```bash
# DataX 并发配置
DATAX_CHANNEL=10              # 根据源库性能调整
DATAX_BYTE_LIMIT=10485760     # 10MB/s

# Airflow Executor 配置
AIRFLOW__CELERY__WORKER_CONCURRENCY=16
AIRFLOW__CELERY__WORKER_MAX_TASKS_PER_CHILD=100
```

### 资源限制

在 `docker-compose.yml` 中添加资源限制：

```yaml
services:
  airflow-api-server:
    deploy:
      resources:
        limits:
          cpus: '2'
          memory: 4G
        reservations:
          cpus: '1'
          memory: 2G
```

---

## 阿里云 CI/CD

项目包含阿里云 Flow 流水线配置文件：`.flow-ci.yaml`

### CI/CD 流程

```
代码推送 → 镜像构建 → 安全扫描 → 推送到镜像仓库 → 部署到 ECS/ACK
```

### 配置步骤

1. **在阿里云创建流水线**
   - 登录阿里云 [Flow](https://flow.aliyun.com)
   - 关联代码仓库（Codeup/GitLab/GitHub）
   - 选择 `.flow-ci.yaml` 作为流水线配置

2. **配置镜像仓库**
   - 创建阿里云容器镜像服务 (ACR) 仓库
   - 在流水线中配置 ACR 凭据

3. **配置部署环境**
   - 准备 ECS 或 ACK 集群
   - 配置 SSH 密钥或 Kubeconfig

4. **运行流水线**
   - 推送代码自动触发
   - 或手动触发运行

### 环境变量配置

在流水线中配置以下敏感信息（不要提交到代码仓库）：

| 变量名 | 说明 | 示例 |
|--------|------|------|
| `ALIYUN_ACR_REGISTRY` | ACR 仓库地址 | `registry.cn-hangzhou.aliyuncs.com` |
| `ALIYUN_ACR_NAMESPACE` | ACR 命名空间 | `your-namespace` |
| `ALIYUN_ACR_USERNAME` | ACR 用户名 | `your-username` |
| `ALIYUN_ACR_PASSWORD` | ACR 密码 | `your-password` |
| `DEPLOY_HOST` | 部署目标主机 | `your-ecs-ip` |
| `DEPLOY_SSH_KEY` | 部署 SSH 密钥 | `-----BEGIN RSA...` |

---

## 监控和告警

### 1. Airflow 内置监控

访问 `http://localhost:8080/metrics` 查看 Prometheus 指标。

### 日志聚合

```bash
# 查看最近失败的任务
docker-compose exec airflow-api-server airflow dag list-failed-tasks

# 导出日志
docker-compose logs --no-log-prefix > airflow.log
```

### 告警配置

在 DAG 中添加失败通知（参考 `dags/test_etl/job_city_stats_etl.py` 中的 `task_failure_callback`）。

---

## 故障排查

### 问题 1: 容器启动失败

```bash
# 检查日志
docker-compose logs airflow-api-server

# 常见原因：
# - 外部 MySQL 连接失败
# - FERNET_KEY 未设置
# - 端口被占用
```

### 问题 2: DAG 不显示

```bash
# 检查 DAG 文件权限
docker-compose exec airflow-api-server ls -la /opt/airflow/dags/

# 检查 DAG 语法
docker-compose exec airflow-api-server python -m py_compile /opt/airflow/dags/test_etl/job_city_stats_etl.py

# 重新加载
docker-compose restart airflow-dag-processor
```

### 问题 3: 示例 DAG 太多

```bash
# 批量删除示例 DAG
docker exec -it pd-etl-airflow-api-server-1 bash
for dag in $(airflow dags list | grep -E 'example|tutorial' | awk '{print $1}'); do
  airflow dags delete -y $dag
done
```

### 问题 4: DataX 执行失败

```bash
# 检查 DataX 配置（JSON 配置文件在 dags 目录下）
docker-compose exec airflow-api-server cat /opt/airflow/dags/test_etl/job_city_stats_sync.json

# DataxOperator 会自动填充连接参数，检查 Connection 配置是否正确
```

---

## 备份和恢复

### 备份 Airflow 元数据库

```bash
# 从外部 MySQL 备份
mysqldump -h airflow-mysql-host -u airflow -p airflow > airflow_backup_$(date +%Y%m%d).sql
```

### 恢复

```bash
# 恢复到外部 MySQL
mysql -h airflow-mysql-host -u airflow -p airflow < airflow_backup_20240101.sql
```
