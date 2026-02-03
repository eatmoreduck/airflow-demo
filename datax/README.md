# DataX 辅助脚本

此目录包含 DataX 相关的辅助脚本和配置文件。

## 目录结构

```
datax/
├── job/          # DataX 任务配置文件
│   └── example_mysql_to_adb.json
└── conf/         # DataX 自定义配置
```

## 使用说明

### 手动执行 DataX 任务

```bash
python ${DATAX_HOME}/bin/datax.py /opt/airflow/datax/job/example_mysql_to_adb.json
```

### 在 Airflow DAG 中使用

参考 `dags/example_etl_dag.py` 中的示例。
