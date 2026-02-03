#!/bin/bash
# ============================================
# pd-etl 快速启动脚本
# 用途: 本地开发环境快速启动
# ============================================

set -e

# 颜色输出
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}========================================"
echo "  pd-etl 项目快速启动"
echo -e "========================================${NC}"

# ============================================
# 1. 检查环境变量文件
# ============================================
if [ ! -f .env ]; then
    echo -e "${YELLOW}未找到 .env 文件，从 .env.example 创建...${NC}"
    cp .env.example .env

    echo -e "${RED}⚠️  请编辑 .env 文件，配置以下必要项：${NC}"
    echo "  - AIRFLOW__DATABASE__SQL_ALCHEMY_CONN（外部 MySQL）"
    echo "  - AIRFLOW__CORE__FERNET_KEY"
    echo "  - AIRFLOW__WEBSERVER__SECRET_KEY"
    echo "  - MYSQL_SOURCE_*（源库配置）"
    echo "  - ADB_TARGET_*（目标库配置）"
    echo ""
    echo "生成安全密钥："
    echo "  Fernet Key: python -c \"from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())\""
    echo "  Secret Key: python -c \"import secrets; print(secrets.token_hex(32))\""
    echo ""
    read -p "配置完成后按 Enter 继续..."
fi

# ============================================
# 2. 检查 Docker
# ============================================
if ! command -v docker &> /dev/null; then
    echo -e "${RED}错误: Docker 未安装${NC}"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}错误: Docker Compose 未安装${NC}"
    exit 1
fi

# ============================================
# 3. 选择启动模式
# ============================================
echo ""
echo "请选择启动模式:"
echo "  1) 首次启动（初始化数据库）"
echo "  2) 正常启动"
echo "  3) 仅构建镜像"
echo "  4) 停止服务"
echo "  5) 查看日志"
echo "  6) 清理并重新启动"
read -p "请输入选项 (1-6): " choice

case $choice in
    1)
        echo -e "${GREEN}首次启动，初始化数据库...${NC}"
        docker-compose build
        docker-compose run --rm airflow-init
        docker-compose up -d
        ;;
    2)
        echo -e "${GREEN}正常启动服务...${NC}"
        docker-compose up -d
        ;;
    3)
        echo -e "${GREEN}构建镜像...${NC}"
        docker-compose build
        ;;
    4)
        echo -e "${YELLOW}停止服务...${NC}"
        docker-compose down
        exit 0
        ;;
    5)
        echo -e "${GREEN}查看日志...${NC}"
        docker-compose logs -f
        exit 0
        ;;
    6)
        echo -e "${YELLOW}停止并清理...${NC}"
        docker-compose down -v
        echo -e "${GREEN}重新启动...${NC}"
        docker-compose build
        docker-compose run --rm airflow-init
        docker-compose up -d
        ;;
    *)
        echo -e "${RED}无效选项${NC}"
        exit 1
        ;;
esac

# ============================================
# 4. 等待服务启动
# ============================================
echo ""
echo -e "${YELLOW}等待服务启动...${NC}"
sleep 5

# ============================================
# 5. 显示服务状态
# ============================================
echo ""
echo -e "${GREEN}========================================"
echo "  服务状态"
echo -e "========================================${NC}"
docker-compose ps

# ============================================
# 6. 显示访问信息
# ============================================
echo ""
echo -e "${GREEN}========================================"
echo "  访问信息"
echo -e "========================================${NC}"
echo "Airflow Web UI: http://localhost:8080"
echo "用户名: admin"
echo "密码: admin"
echo ""
echo "常用命令:"
echo "  查看日志: docker-compose logs -f [service-name]"
echo "  进入容器: docker-compose exec airflow-api-server bash"
echo "  列出 DAG: docker-compose exec airflow-api-server airflow dags list"
echo "  启用 DAG: docker-compose exec airflow-api-server airflow dags unpause <dag_id>"
echo ""
echo -e "${YELLOW}⚠️  首次登录后请修改密码！${NC}"
