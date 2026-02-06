#!/bin/bash
set -e

# ================================
# 环境变量检查（部署条件过滤）
# ================================

# 尝试找到环境配置文件
ENV_FILE=$(ls /opt/yemi_app_env/*.conf 2>/dev/null | head -n 1)

if [ -z "$ENV_FILE" ]; then
  echo "错误: 未找到环境配置文件 (/opt/yemi_app_env/*.conf)"
  exit 1
fi

echo "找到环境配置文件: $ENV_FILE"
source "$ENV_FILE"

EXPECTED_NAMESPACE="a52c927a-ab4a-41e9-8e74-4db9d68aa9ce"
# 检查 NACOS_NAMESPACE 是否匹配
if [ "${NACOS_NAMESPACE}" != "${EXPECTED_NAMESPACE}" ]; then
  echo "跳过部署: NACOS_NAMESPACE 不匹配 (${NACOS_NAMESPACE} != ${EXPECTED_NAMESPACE})"
  exit 0
fi

echo "✓ 部署条件匹配，开始部署"

# ================================
# 配置变量
# ================================
DEPLOY_PATH="/root/application/airflow"
FULL_IMAGE="${IMAGE}"

echo "=========================================="
echo "完整部署流程"
echo "=========================================="

# ================================
# 步骤 1：创建目录结构
# ================================
echo "步骤 1/6：创建目录结构..."
mkdir -p ${DEPLOY_PATH}/{dags,logs,config,data}

# 修复所有目录权限（airflow 用户 UID=50000）
echo "修复目录权限..."
chown -R 50000:0 ${DEPLOY_PATH}
chmod -R 775 ${DEPLOY_PATH}
echo "✓ 目录创建完成，权限已修复"

# ================================
# 步骤 2：创建密码文件
# ================================
echo "步骤 2/6：创建密码文件..."
cat > ${DEPLOY_PATH}/config/passwords.json << 'EOF'
{"admin": "DZKSegcBxh5a8fZk"}
EOF
echo "✓ 密码文件创建完成"

# ================================
# 步骤 3：创建 docker-compose.yml
# ================================
echo "步骤 3/6：创建 docker-compose.yml..."
cat > ${DEPLOY_PATH}/docker-compose.yml << EOF
x-airflow-common:
  &airflow-common
  image: ${FULL_IMAGE}
  env_file:
    - .env
  environment:
    &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
    AIRFLOW__CORE__FERNET_KEY: \${AIRFLOW__CORE__FERNET_KEY:-ckx4KCYUrdiU+qDeFs1UxRWr8eYWdw2EzGXkTN0QNTY=}
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS: admin:ADMIN
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE: /opt/airflow/config/passwords.json
    AIRFLOW__API__SECRET_KEY: \${AIRFLOW__API__SECRET_KEY:-4f86782096789678967896789678967896789678967896789678967896789678}
    AIRFLOW__API_AUTH__JWT_SECRET: \${AIRFLOW__API_AUTH__JWT_SECRET:-G28SNmeces_cHd2XhkO1aQbcdefghijk}
    DATAX_HOME: /opt/datax
  volumes:
    - ./dags:/opt/airflow/dags
    - ./logs:/opt/airflow/logs
    - ./data:/opt/airflow/data
    - ./config:/opt/airflow/config
  user: "50000:0"

services:
  airflow-api-server:
    <<: *airflow-common
    command: api-server
    ports:
      - "8099:8080"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/api/v2/monitor/health"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: always

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    healthcheck:
      test: ["CMD-SHELL", "airflow jobs check --job-type SchedulerJob --hostname \$$(hostname)"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: always

  airflow-dag-processor:
    <<: *airflow-common
    command: dag-processor
    healthcheck:
      test: ["CMD-SHELL", "airflow jobs check --job-type DagProcessorJob --hostname \$$(hostname)"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: always

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        mkdir -p /opt/airflow/logs /opt/airflow/dags
        airflow db migrate
        echo 'Database migration completed!'
    environment:
      <<: *airflow-common-env
    restart: on-failure
EOF
echo "✓ docker-compose.yml 创建完成"

# ================================
# 步骤 4：创建 .env 文件
# ================================
echo "步骤 4/6：创建 .env 文件..."
cat > ${DEPLOY_PATH}/.env << 'EOF'
# ========================================
# Airflow 配置
# ========================================
AIRFLOW__CORE__EXECUTOR=LocalExecutor

# Airflow 元数据库连接（使用你已有的外部 MySQL）
# 格式: mysql+pymysql://用户名:密码@主机:端口/数据库名
# 本地docker 测试
# AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=mysql+pymysql://airflow:**!!!airflow2026!!!**@192.168.5.175:3306/airflow

# 线上环境
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=mysql+pymysql://airflow_rw:Fhe2R5WafLa_pt3@rm-gs51qx587j46wrs08.mysql.singapore.rds.aliyuncs.com:3306/pd_airflow?charset=utf8mb4&init_command=SET+SESSION+sql_mode%3D%27ONLY_FULL_GROUP_BY%2CSTRICT_TRANS_TABLES%2CERROR_FOR_DIVISION_BY_ZERO%2CNO_ENGINE_SUBSTITUTION%27

# ========================================
# 安全密钥配置（必须配置！）
# ========================================
# ⚠️ 生产环境必须修改以下密钥，否则无法启动或存在严重安全风险！
#
# 生成 Fernet Key（用于加密敏感信息）
AIRFLOW__CORE__FERNET_KEY=ckx4KCYUrdiU+qDeFs1UxRWr8eYWdw2EzGXkTN0QNTY=

# 生成 Secret Key（用于会话管理）
AIRFLOW__API__SECRET_KEY=4f86782096789678967896789678967896789678967896789678967896789678

# ========================================
# Airflow 其他配置
# ========================================
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
# AIRFLOW__CORE__LOAD_EXAMPLES=False

# ========================================
# DataX 配置
# ========================================
DATAX_HOME=/opt/datax

# ========================================
# 其他基础配置
# ========================================
# 其他配置使用默认值
EOF
echo "✓ .env 文件创建完成"
echo "⚠️  请手动修改 .env 文件中的数据库连接信息！"

# ================================
# 步骤 5：拉取镜像
# ================================
echo "步骤 5/6：拉取镜像..."
echo "镜像地址: ${FULL_IMAGE}"
cd ${DEPLOY_PATH}
docker compose pull
echo "✓ 镜像拉取完成"

# ================================
# 步骤 6：启动服务
# ================================
echo "步骤 6/6：启动服务..."

# 启动前再次确保权限正确
echo "最后检查权限..."
chown -R 50000:0 ${DEPLOY_PATH}
chmod -R 775 ${DEPLOY_PATH}

docker compose down
docker compose up -d

# 等待服务启动
echo "等待服务启动（60秒）..."
sleep 60

# 检查状态
echo "=========================================="
echo "服务状态："
docker compose ps

echo "=========================================="
echo "✓ 部署完成！"
echo ""
echo "访问地址："
echo "  - Airflow Web: http://服务器IP:8099"
echo "  - 默认用户: admin"
echo "  - 默认密码: DZKSegcBxh5a8fZk"
echo ""
echo "⚠️  重要提示："
echo "  1. 请先修改 .env 文件中的数据库连接信息"
echo "  2. 然后执行: docker compose run --rm airflow-init"
echo "  3. 最后执行: docker compose up -d"
echo "=========================================="
