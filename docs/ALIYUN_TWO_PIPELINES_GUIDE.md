# 阿里云双流水线部署指南

本文介绍如何创建两个独立的流水线，分别处理完整部署和快速更新场景。

---

## 为什么需要两个流水线？

### 单流水线的问题

在图形化界面中，很难实现这样的逻辑：

```yaml
if 文件变更 in ["Dockerfile", "pyproject.toml"]:
    构建镜像 + 重启服务
else if 文件变更 in ["dags/*.py"]:
    只同步 DAG 文件
```

### 双流水线的优势

| 特性 | 完整部署流水线 | 快速更新流水线 |
|------|--------------|--------------|
| **触发分支** | `main` | `dev` |
| **镜像构建** | ✅ 每次构建 | ❌ 跳过 |
| **容器重启** | ✅ 每次重启 | ❌ 无需重启 |
| **执行时间** | 5-10 分钟 | 30 秒 |
| **适用场景** | 依赖变更、配置变更 | DAG 调试、业务开发 |

---

## 两个流水线的设计

### 流水线 1：完整部署流水线

```
名称：pd-etl-full-deploy
触发：push → main 分支

流程：
┌─────────┐    ┌─────────┐    ┌─────────┐
│ 构建镜像 │ →  │ 推送镜像 │ →  │ 重启服务 │
└─────────┘    └─────────┘    └─────────┘
```

### 流水线 2：快速更新流水线

```
名称：pd-etl-quick-update
触发：push → dev 分支

流程：
┌─────────┐
│ 同步 DAG │
└─────────┘
```

---

## 创建流水线 1：完整部署

### 步骤 1：创建流水线

1. 登录云效 Flow：https://flow.aliyun.com

2. 点击 **「新建流水线」**

3. 选择 **「空白流水线」**

4. 填写基本信息：
   - **名称**：`pd-etl-full-deploy`
   - **描述**：`完整部署 - 构建镜像并重启服务`
   - **所属项目**：选择你的项目

5. 点击 **「创建」**

### 步骤 2：配置触发器

1. 点击 **「添加触发器」**

2. 选择 **「代码触发」**

3. 配置：
   - **代码源**：选择你的仓库
   - **分支**：只勾选 `main`
   - **触发事件**：`Push 代码`

4. 点击 **「确定」**

### 步骤 3：添加构建阶段

点击 **「添加阶段」**：

```
阶段名称：build
描述：构建并推送 Docker 镜像
```

#### 添加任务：Docker 构建

在 `build` 阶段下，点击 **「添加任务」**：

1. 选择 **「Docker 构建」**

2. 配置：
   ```
   任务名称：构建 Airflow 镜像

   镜像仓库：
   ├─ 仓库地址：registry.cn-hangzhou.aliyuncs.com
   ├─ 命名空间：your-namespace
   ├─ 仓库名称：pd-etl-airflow
   └─ 标签：${PIPELINE_ID}

   构建配置：
   ├─ Dockerfile 路径：Dockerfile
   └─ 构建上下文：.

   认证：
   ├─ 用户名：${DOCKER_USERNAME}
   └─ 密码：${DOCKER_PASSWORD}
   ```

3. 点击 **「确定」**

### 步骤 4：添加部署阶段

点击 **「添加阶段」**：

```
阶段名称：deploy
描述：部署到 ECS 服务器
```

#### 添加任务：主机部署

在 `deploy` 阶段下，点击 **「添加任务」**：

1. 选择 **「主机部署」**

2. 配置：
   ```
   任务名称：重启 Airflow 服务

   部署目标：
   ├─ 方式：主机组
   ├─ 主机组：pd-etl-hosts
   └─ 主机：airflow-server-01

   部署脚本：见下方
   ```

3. 部署脚本：

```bash
#!/bin/bash
set -e

DEPLOY_PATH="/root/application/pd-etl"
IMAGE_TAG="${PIPELINE_ID}"

echo "=========================================="
echo "完整部署流程"
echo "=========================================="

cd $DEPLOY_PATH

# 步骤 1：拉取最新镜像
echo "步骤 1/3：拉取最新镜像..."
docker-compose pull

# 步骤 2：停止旧容器
echo "步骤 2/3：停止旧容器..."
docker-compose down

# 步骤 3：启动新容器
echo "步骤 3/3：启动新容器..."
docker-compose up -d

# 等待服务启动
echo "等待服务启动（30秒）..."
sleep 30

# 检查状态
echo "=========================================="
echo "服务状态："
docker-compose ps

echo "✓ 完整部署完成！"
echo "访问地址：http://服务器IP:8099"
echo "=========================================="
```

4. 点击 **「确定」**

### 步骤 5：配置环境变量

点击右上角 **「变量设置」**：

| 变量名 | 值 | 类型 |
|-------|---|------|
| `DOCKER_USERNAME` | 你的 ACR 用户名 | 密密 |
| `DOCKER_PASSWORD` | 你的 ACR 密码 | 密密 |

### 步骤 6：保存并运行

1. 点击 **「保存」**

2. 点击 **「立即运行」** 测试

---

## 创建流水线 2：快速更新

### 步骤 1：创建流水线

1. 点击 **「新建流水线」**

2. 选择 **「空白流水线」**

3. 填写基本信息：
   - **名称**：`pd-etl-quick-update`
   - **描述**：`快速更新 - 只同步 DAG 文件`
   - **所属项目**：选择你的项目

4. 点击 **「创建」**

### 步骤 2：配置触发器

1. 点击 **「添加触发器」**

2. 选择 **「代码触发」**

3. 配置：
   - **代码源**：选择你的仓库
   - **分支**：只勾选 `dev`
   - **触发事件**：`Push 代码`

4. 点击 **「确定」**

### 步骤 3：添加同步阶段

点击 **「添加阶段」**：

```
阶段名称：sync
描述：同步 DAG 文件
```

#### 添加任务：主机部署

在 `sync` 阶段下，点击 **「添加任务」**：

1. 选择 **「主机部署」**

2. 配置：
   ```
   任务名称：同步 DAG 文件

   部署目标：
   ├─ 方式：主机组
   ├─ 主机组：pd-etl-hosts
   └─ 主机：airflow-server-01

   部署脚本：见下方
   ```

3. 部署脚本：

```bash
#!/bin/bash
set -e

DEPLOY_PATH="/root/application/pd-etl"

echo "=========================================="
echo "快速更新流程（只同步 DAG）"
echo "=========================================="

cd $DEPLOY_PATH

# 步骤 1：同步 dags 目录
echo "步骤 1/2：同步 DAG 文件..."
rsync -avz --delete \
  --exclude '__pycache__' \
  --exclude '*.pyc' \
  --exclude '.git' \
  dags/ $DEPLOY_PATH/dags/

# 步骤 2：触发 DAG 重载（无需重启容器）
echo "步骤 2/2：触发 DAG 重载..."
# Airflow 3 的 DAG Processor 会自动检测文件变化
# 也可以手动触发：
docker-compose exec -T airflow-dag-processor airflow dags list > /dev/null 2>&1 || true

echo "=========================================="
echo "✓ DAG 文件同步完成！"
echo "Airflow 将在 30 秒内自动重载 DAG"
echo "无需重启服务"
echo "=========================================="
```

4. 点击 **「确定」**

### 步骤 4：保存并运行

1. 点击 **「保存」**

2. 点击 **「立即运行」** 测试

---

## 两个流水线的对比

### 完整部署流水线（main 分支）

```
触发：git push origin main

执行时间：5-10 分钟

操作：
✅ 构建 Docker 镜像
✅ 推送到 ACR
✅ 拉取新镜像
✅ 重启容器
✅ 更新 DAG 文件

使用场景：
- 修改了 Dockerfile
- 修改了 pyproject.toml（依赖变更）
- 修改了 docker-compose.yml
- 首次部署
- 版本发布
```

### 快速更新流水线（dev 分支）

```
触发：git push origin dev

执行时间：30 秒

操作：
❌ 不构建镜像
❌ 不推送镜像
❌ 不重启容器
✅ 只同步 DAG 文件
✅ Airflow 自动重载

使用场景：
- 开发调试 DAG
- 修改 ETL 逻辑
- 调整调度时间
- 修改 SQL 查询
```

---

## 开发工作流程

### 日常开发（快速迭代）

```bash
# 1. 在 dev 分支开发
git checkout dev

# 2. 修改 DAG 文件
vim dags/test_etl/my_etl_dag.py

# 3. 提交并推送（触发快速更新）
git add dags/
git commit -m "feat: 添加新的 ETL 逻辑"
git push origin dev

# ✅ 30 秒后 DAG 自动更新，无需等待构建
```

### 重要变更（完整部署）

```bash
# 1. 在 main 分支进行重要变更
git checkout main

# 2. 修改依赖或 Dockerfile
vim pyproject.toml
# 或
vim Dockerfile

# 3. 合并 dev 分支的 DAG 修改
git merge dev

# 4. 推送（触发完整部署）
git push origin main

# ✅ 重新构建镜像并重启服务
```

### 首次部署

```bash
# 1. 首次部署必须使用完整部署
git checkout main

# 2. 推送代码
git push origin main

# 3. 运行「完整部署流水线」
# 等待镜像构建和服务启动
```

---

## 主机组配置（两个流水线共用）

### 创建主机组

1. 在云效 Flow 中，点击 **「主机组」**

2. 点击 **「新建主机组」**：

   ```
   主机组名称：pd-etl-hosts
   描述：PD ETL 项目部署服务器（双流水线共用）
   标签：pd-etl, airflow
   ```

3. 点击 **「添加主机」**：

   ```
   主机名：airflow-server-01
   IP 地址：47.xxx.xxx.xxx
   端口：22
   用户名：root
   密码：your-password
   ```

### 两个流水线都使用同一个主机组

- 流水线 1（完整部署）：选择 `pd-etl-hosts`
- 流水线 2（快速更新）：选择 `pd-etl-hosts`

---

## 环境变量配置（两个流水线共用）

### 流水线 1 需要的变量

| 变量名 | 说明 |
|-------|------|
| `DOCKER_USERNAME` | ACR 用户名 |
| `DOCKER_PASSWORD` | ACR 密码 |

### 流水线 2 需要的变量

| 变量名 | 说明 |
|-------|------|
| 无 | 快速更新不需要特殊变量 |

---

## 实际使用示例

### 场景 1：开发新 DAG

```bash
# 切换到 dev 分支
git checkout dev

# 创建新 DAG
vim dags/test_etl/new_etl_dag.py

# 提交并推送（触发快速更新）
git add dags/
git commit -m "feat: 添加用户统计 ETL"
git push origin dev

# ✅ 30 秒后生效
```

### 场景 2：修复 DAG bug

```bash
# 在 dev 分支修复
git checkout dev
vim dags/test_etl/job_city_stats_etl.py

# 快速提交测试
git add dags/
git commit -m "fix: 修复城市统计 SQL 错误"
git push origin dev

# ✅ 30 秒后生效，验证修复
```

### 场景 3：添加新依赖

```bash
# 切换到 main 分支
git checkout main

# 修改依赖文件
vim pyproject.toml
# 添加：pandas==2.2.0

# 提交并推送（触发完整部署）
git add pyproject.toml
git commit -m "feat: 添加 pandas 依赖"
git push origin main

# ✅ 重新构建镜像并重启
```

### 场景 4：发布到生产

```bash
# 1. 合并 dev 到 main
git checkout main
git merge dev

# 2. 推送（触发完整部署）
git push origin main

# ✅ 包含所有 DAG 变更的新版本部署完成
```

---

## 流水线执行流程图

```
┌─────────────────────────────────────────────────────────────┐
│                        开发工作流程                           │
└─────────────────────────────────────────────────────────────┘

   dev 分支开发                    main 分支发布
        │                               │
        ▼                               ▼
   修改 DAG 文件                  合并代码变更
   调试业务逻辑                      添加新依赖
        │                               │
        ▼                               ▼
   git push origin dev          git push origin main
        │                               │
        ▼                               ▼
┌───────────────┐              ┌───────────────┐
│ 快速更新流水线  │              │ 完整部署流水线  │
├───────────────┤              ├───────────────┤
│ • 同步 DAG     │              │ • 构建镜像     │
│ • 30 秒完成    │              │ • 推送镜像     │
│ • 无需重启     │              │ • 重启服务     │
│ • 自动重载     │              │ • 5-10 分钟    │
└───────┬───────┘              └───────┬───────┘
        │                               │
        ▼                               ▼
   DAG 立即生效                   新版本上线
   继续开发调试                   生产环境更新
        │                               │
        └───────────────┬───────────────┘
                        ▼
                   完成部署
```

---

## 常见问题

### Q1：如何判断用哪个流水线？

**简单规则：**
- 修改了 `dags/` 目录下的文件 → 用 dev 分支 + 快速更新
- 修改了其他文件（Dockerfile、pyproject.toml 等）→ 用 main 分支 + 完整部署

### Q2：快速更新会不会遗漏文件？

**不会。** rsync 的 `--delete` 参数会确保目标目录和源目录完全一致。

### Q3：两个流水线可以同时运行吗？

**可以。** 但建议避免同时推送 main 和 dev 分支，可能导致冲突。

### Q4：如何回滚？

**完整部署回滚：**
```bash
# 在流水线中，选择之前的构建 ID 重新运行
```

**快速更新回滚：**
```bash
# 撤销 dev 分支的最新提交
git revert HEAD
git push origin dev
```

---

## 总结

### 两个流水线的好处

| 好处 | 说明 |
|-----|------|
| **开发效率高** | DAG 修改 30 秒生效，无需等待构建 |
| **职责清晰** | 代码变更和镜像变更分开处理 |
| **节省资源** | 减少不必要的镜像构建 |
| **易于理解** | 图形化配置，无需写复杂的 if 条件 |
| **灵活控制** | 根据需求选择合适的流水线 |

### 快速上手

1. 先创建「完整部署流水线」，测试首次部署
2. 再创建「快速更新流水线」，提升开发效率
3. 日常在 dev 分支开发，main 分支发布

---

> **下一步**：按照指南创建两个流水线，有任何问题随时截图给我看！
