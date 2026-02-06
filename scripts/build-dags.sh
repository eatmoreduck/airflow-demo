#!/bin/bash
set -e

echo "=========================================="
echo "打包 DAGs 文件"
echo "=========================================="

# ================================
# 配置
# ================================
VERSION="${PIPELINE_ID:-$(date +%Y%m%d%H%M%S)}"
PACKAGE_NAME="dags-${VERSION}.tar.gz"
PACKAGE_PATH="${PACKAGE_NAME}"

echo "版本: ${VERSION}"
echo "包名: ${PACKAGE_NAME}"

# ================================
# 打包 DAGs
# ================================
echo "打包 dags 目录..."

# 清理临时文件
find dags -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find dags -type f -name "*.pyc" -delete 2>/dev/null || true

# 打包
tar -czf ${PACKAGE_PATH} -C dags .

echo "✓ 打包完成: ${PACKAGE_PATH}"
ls -lh ${PACKAGE_PATH}

# ================================
# 上传到云效制品仓库
# ================================
echo "上传到制品仓库..."

# 使用云效通用制品上传命令
# 注意：PACKAGE_URL 和 PACKAGE_TOKEN 由云效自动注入
if [ -n "${PACKAGE_URL}" ] && [ -n "${PACKAGE_TOKEN}" ]; then
  curl -X PUT "${PACKAGE_URL}" \
    -H "X-Package-Token: ${PACKAGE_TOKEN}" \
    -T "${PACKAGE_PATH}"
  echo "✓ 上传完成"
else
  echo "警告: 未检测到制品仓库环境变量"
  echo "PACKAGE_URL: ${PACKAGE_URL:-未设置}"
  echo "PACKAGE_TOKEN: ${PACKAGE_TOKEN:-未设置}"
  echo "请在云效流水线中配置「上传制品」任务"
fi

echo "=========================================="
echo "✓ 构建完成"
echo "=========================================="
