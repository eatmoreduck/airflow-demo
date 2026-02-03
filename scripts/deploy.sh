#!/bin/bash
# ============================================
# pd-etl 项目部署脚本
# 用法: bash deploy.sh [镜像地址]
# ============================================

set -e  # 遇到错误立即退出
set -u  # 使用未定义的变量时报错
set -o pipefail  # 管道命令失败时退出

# ============================================
# 配置变量
# ============================================
PROJECT_DIR="/opt/pd-etl"
COMPOSE_FILE="$PROJECT_DIR/docker-compose.yml"
ENV_FILE="$PROJECT_DIR/.env"
BACKUP_DIR="$PROJECT_DIR/backups"
LOG_FILE="/var/log/pd-etl-deploy.log"

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# ============================================
# 日志函数
# ============================================
log() {
    echo -e "${GREEN}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $*" | tee -a "$LOG_FILE"
}

error() {
    echo -e "${RED}[$(date '+%Y-%m-%d %H:%M:%S')] ERROR:${NC} $*" | tee -a "$LOG_FILE" >&2
}

warn() {
    echo -e "${YELLOW}[$(date '+%Y-%m-%d %H:%M:%S')] WARN:${NC} $*" | tee -a "$LOG_FILE"
}

# ============================================
# 帮助信息
# ============================================
show_help() {
    cat << EOF
用法: bash deploy.sh [选项] [镜像地址]

选项:
    -h, --help              显示帮助信息
    -b, --backup            部署前备份
    -r, --rollback [版本]   回滚到指定版本
    -s, --stop              停止服务
    -e, --env-file FILE     指定环境变量文件

示例:
    bash deploy.sh                                    # 使用默认配置部署
    bash deploy.sh registry.example.com/pd-etl:latest  # 部署指定镜像
    bash deploy.sh --rollback 20240101                # 回滚到指定版本
    bash deploy.sh -b --backup                        # 备份后部署

EOF
}

# ============================================
# 参数解析
# ============================================
BACKUP=false
ROLLBACK_VERSION=""
DOCKER_IMAGE=""

while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--help)
            show_help
            exit 0
            ;;
        -b|--backup)
            BACKUP=true
            shift
            ;;
        -r|--rollback)
            ROLLBACK_VERSION="$2"
            shift 2
            ;;
        -s|--stop)
            STOP_ONLY=true
            shift
            ;;
        -e|--env-file)
            ENV_FILE="$2"
            shift 2
            ;;
        *)
            DOCKER_IMAGE="$1"
            shift
            ;;
    esac
done

# ============================================
# 前置检查
# ============================================
check_prerequisites() {
    log "检查前置条件..."

    # 检查 Docker
    if ! command -v docker &> /dev/null; then
        error "Docker 未安装"
        exit 1
    fi

    # 检查 Docker Compose
    if ! command -v docker-compose &> /dev/null; then
        error "Docker Compose 未安装"
        exit 1
    fi

    # 检查项目目录
    if [ ! -d "$PROJECT_DIR" ]; then
        error "项目目录不存在: $PROJECT_DIR"
        exit 1
    fi

    # 检查环境变量文件
    if [ ! -f "$ENV_FILE" ]; then
        error "环境变量文件不存在: $ENV_FILE"
        error "请先创建 .env 文件并配置相关变量"
        exit 1
    fi

    log "前置检查完成"
}

# ============================================
# 备份函数
# ============================================
backup_data() {
    log "开始备份数据..."

    # 创建备份目录
    mkdir -p "$BACKUP_DIR"
    BACKUP_FILE="$BACKUP_DIR/backup_$(date +%Y%m%d_%H%M%S).tar.gz"

    # 备份关键数据
    tar -czf "$BACKUP_FILE" \
        -C "$PROJECT_DIR" \
        data/ \
        logs/ \
        .env \
        docker-compose.yml \
        2>/dev/null || warn "部分文件备份失败"

    log "备份完成: $BACKUP_FILE"

    # 清理 7 天前的备份
    find "$BACKUP_DIR" -name "backup_*.tar.gz" -mtime +7 -delete
}

# ============================================
# 拉取镜像
# ============================================
pull_image() {
    local image="$1"

    if [ -z "$image" ]; then
        # 如果没有指定镜像，从 docker-compose.yml 读取
        log "使用 docker-compose.yml 中的镜像配置"
        return
    fi

    log "拉取镜像: $image"
    docker pull "$image" || {
        error "镜像拉取失败: $image"
        exit 1
    }

    # 更新 docker-compose.yml 中的镜像
    log "更新 docker-compose.yml 镜像配置"
    sed -i.bak "s|image:.*|image: $image|g" "$COMPOSE_FILE"
}

# ============================================
# 部署应用
# ============================================
deploy_app() {
    log "开始部署..."

    cd "$PROJECT_DIR"

    # 重新创建 docker-compose.yml（如果被修改）
    if [ -f "$COMPOSE_FILE.bak" ]; then
        mv "$COMPOSE_FILE.bak" "$COMPOSE_FILE"
    fi

    # 如果指定了镜像，使用环境变量覆盖
    if [ -n "$DOCKER_IMAGE" ]; then
        export IMAGE_NAME="$DOCKER_IMAGE"
    fi

    # 拉取最新镜像
    log "拉取最新镜像..."
    docker-compose pull

    # 停止旧服务
    log "停止旧服务..."
    docker-compose down

    # 启动新服务
    log "启动新服务..."
    docker-compose up -d

    # 等待服务启动
    log "等待服务启动..."
    sleep 10

    # 检查服务状态
    log "检查服务状态..."
    docker-compose ps

    # 检查健康状态
    if docker-compose ps | grep -q "Up (healthy)"; then
        log "部署成功！服务运行正常"
    else
        warn "服务启动完成，但健康检查可能未通过"
        log "请检查日志: docker-compose logs -f"
    fi
}

# ============================================
# 回滚函数
# ============================================
rollback() {
    local version="$1"

    log "开始回滚到版本: $version"

    # 查找备份文件
    local backup_file=$(find "$BACKUP_DIR" -name "backup_${version}*.tar.gz" | head -n1)

    if [ -z "$backup_file" ]; then
        error "未找到版本 $version 的备份文件"
        exit 1
    fi

    log "使用备份文件: $backup_file"

    # 停止当前服务
    cd "$PROJECT_DIR"
    docker-compose down

    # 恢复备份
    log "恢复备份数据..."
    tar -xzf "$backup_file" -C "$PROJECT_DIR"

    # 重启服务
    docker-compose up -d

    log "回滚完成"
}

# ============================================
# 停止服务
# ============================================
stop_services() {
    log "停止服务..."
    cd "$PROJECT_DIR"
    docker-compose down
    log "服务已停止"
}

# ============================================
# 主流程
# ============================================
main() {
    log "=========================================="
    log "pd-etl 部署脚本开始执行"
    log "=========================================="

    # 检查前置条件
    check_prerequisites

    # 处理回滚
    if [ -n "$ROLLBACK_VERSION" ]; then
        rollback "$ROLLBACK_VERSION"
        exit 0
    fi

    # 处理停止
    if [ "${STOP_ONLY:-false}" = "true" ]; then
        stop_services
        exit 0
    fi

    # 备份
    if [ "$BACKUP" = true ]; then
        backup_data
    fi

    # 拉取镜像
    if [ -n "$DOCKER_IMAGE" ]; then
        pull_image "$DOCKER_IMAGE"
    fi

    # 部署应用
    deploy_app

    # 清理旧镜像
    log "清理未使用的 Docker 镜像..."
    docker image prune -f

    log "=========================================="
    log "部署脚本执行完成"
    log "=========================================="
}

# 捕获错误
trap 'error "部署失败，请检查日志: $LOG_FILE"' ERR

# 执行主流程
main
