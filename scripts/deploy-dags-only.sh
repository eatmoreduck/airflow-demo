#!/bin/bash
set -e
DEPLOY_PATH="/root/application/airflow"
DAGS_DIR="${DEPLOY_PATH}/dags"
PKG="${PACKAGE_PATH:-${DEPLOY_PATH}/tmp/package.tgz}"
TMP="/tmp/dags-extract"

mkdir -p ${TMP} ${DAGS_DIR}
tar -xzf ${PKG} -C ${TMP}
rm -rf ${DAGS_DIR}/*
cp -r ${TMP}/* ${DAGS_DIR}/
chown -R 50000:0 ${DAGS_DIR}
chmod -R 755 ${DAGS_DIR}
rm -rf ${TMP}

echo "✓ Done"
ls -la ${DAGS_DIR}
cd ${DEPLOY_PATH} && docker compose restart airflow-dag-processor 2>/dev/null || true
