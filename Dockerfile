# 使用官方 Airflow 3 基础镜像 (原生支持 ARM64/M1)
FROM apache/airflow:3.1.6-python3.12

USER root

# 1. 安装系统依赖 (DataX 所需的 Java + 编译 mysqlclient 所需的工具)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    wget \
    gcc \
    pkg-config \
    default-libmysqlclient-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# 2. 安装 DataX
ENV DATAX_HOME=/opt/datax
RUN wget -q https://datax-opensource.oss-cn-hangzhou.aliyuncs.com/202309/datax.tar.gz \
    && tar -zxvf datax.tar.gz -C /opt/ \
    && rm datax.tar.gz \
    && chown -R airflow:0 $DATAX_HOME

# 3. 安装项目依赖
WORKDIR /opt/airflow
COPY --chown=airflow:0 pyproject.toml README.md ./

USER airflow
RUN pip install --no-cache-dir --user .

# 4. 环境变量配置
ENV PATH="${DATAX_HOME}/bin:/home/airflow/.local/bin:${PATH}"
ENV AIRFLOW_HOME=/opt/airflow

# 复制项目代码并确保权限正确
COPY --chown=airflow:0 . .

EXPOSE 8080

CMD ["api-server"]
