#!/bin/bash
set -e

# ================================
# 环境变量检查（部署条件过滤）
# ================================

ENV_FILE=$(ls /opt/yemi_app_env/*.conf 2>/dev/null | head -n 1)

if [ -z "$ENV_FILE" ]; then
  echo "错误: 未找到环境配置文件 (/opt/yemi_app_env/*.conf)"
  exit 1
fi

echo "找到环境配置文件: $ENV_FILE"
source "$ENV_FILE"

EXPECTED_NAMESPACE="a52c927a-ab4a-41e9-8e74-4db9d68aa9ce"

if [ "${NACOS_NAMESPACE}" != "${EXPECTED_NAMESPACE}" ]; then
  echo "跳过部署: NACOS_NAMESPACE 不匹配 (${NACOS_NAMESPACE} != ${EXPECTED_NAMESPACE})"
  exit 0
fi

echo "✓ 部署条件匹配，开始更新 DAGs"

# ================================
# 配置
# ================================
DEPLOY_PATH="/root/application/airflow"
DAGS_DIR="${DEPLOY_PATH}/dags"

# ================================
# 更新 DAGs
# ================================

cd ${DEPLOY_PATH}

echo "同步 DAG 文件到 ${DAGS_DIR}..."

# 清理旧的 __pycache__
find ${DAGS_DIR} -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find ${DAGS_DIR} -type f -name "*.pyc" -delete 2>/dev/null || true

# 删除旧的 dags 目录（保留自定义配置）
rm -rf ${DAGS_DIR}/*

# 复制新的 DAGs 文件
cp -r /opt/yemi_app/pd-etl/dags/* ${DAGS_DIR}/

# 设置权限
chown -R 50000:0 ${DAGS_DIR}
chmod -R 755 ${DAGS_DIR}

echo "✓ DAGs 更新完成"
echo "Airflow 将在 30 秒内自动重载 DAG"

# 触发 DAG 重载（可选）
docker compose exec -T airflow-dag-processor airflow dags list > /dev/null 2>&1 || true

echo "=========================================="
echo "✓ 快速更新完成！"
echo "=========================================="
