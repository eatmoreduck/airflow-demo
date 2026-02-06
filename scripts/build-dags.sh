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

echo "版本: ${VERSION}"
echo "包名: ${PACKAGE_NAME}"

# ================================
# 清理临时文件
# ================================
echo "清理临时文件..."
find dags -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find dags -type f -name "*.pyc" -delete 2>/dev/null || true
find dags -type f -name "*.pyo" -delete 2>/dev/null || true

# ================================
# 打包 DAGs
# ================================
echo "打包 dags 目录..."
tar -czf ${PACKAGE_NAME} -C dags .

echo "✓ 打包完成: ${PACKAGE_NAME}"
ls -lh ${PACKAGE_NAME}

echo "=========================================="
echo "✓ 构建完成"
echo "包文件: ${PACKAGE_NAME}"
echo "请在云效流水线中配置「上传到制品仓库」步骤"
echo "=========================================="
