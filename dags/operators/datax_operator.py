# -*- coding: utf-8 -*-
"""
DataX Operator for Apache Airflow 3.x

支持从 Airflow Connection 自动填充数据库连接参数，
只需在 JSON 配置中指定 connId 即可。

使用示例：
    task = DataxOperator(
        task_id='sync_data',
        json_config='/opt/airflow/datax/job/my_job.json',  # 或直接传 JSON 字符串
    )

JSON 配置示例（使用 connId）：
{
    "job": {
        "content": [{
            "reader": {
                "name": "mysqlreader",
                "parameter": {
                    "connId": "rds-mysql",  # Airflow Connection ID
                    "column": ["*"],
                    "connection": [{"table": ["users"]}]
                }
            },
            "writer": {
                "name": "mysqlwriter",
                "parameter": {
                    "connId": "test-db",  # Airflow Connection ID
                    "column": ["*"],
                    "connection": [{"table": ["users"]}]
                }
            }
        }],
        "setting": {"speed": {"channel": 3}}
    }
}
"""
import json
import os
import re
import signal
import tempfile
from subprocess import PIPE, STDOUT, Popen
from typing import Any

from airflow.exceptions import AirflowException
from airflow.sdk.bases.hook import BaseHook
from airflow.models import BaseOperator


class DataxOperator(BaseOperator):
    """
    执行 DataX 数据同步任务。
    
    支持从 Airflow Connection 自动填充连接参数，
    在 JSON 配置的 reader/writer parameter 中添加 connId 字段即可。
    
    :param json_config: DataX JSON 配置，可以是文件路径或 JSON 字符串
    :param datax_home: DataX 安装目录，默认从环境变量 DATAX_HOME 获取
    :param python_bin: Python 解释器路径，默认 'python'
    :param xcom_push: 是否将最后一行输出推送到 XCom
    :param env: 额外的环境变量
    :param output_encoding: 输出编码
    """
    
    template_fields = ('env',)  # json_config 不作为模板处理
    ui_color = '#e6f7ff'
    
    def __init__(
        self,
        json_config: str,
        datax_home: str | None = None,
        python_bin: str = 'python',
        xcom_push: bool = False,
        env: dict | None = None,
        output_encoding: str = 'utf-8',
        **kwargs
    ):
        super().__init__(**kwargs)
        self.json_config = json_config
        self.datax_home = datax_home or os.environ.get('DATAX_HOME', '/opt/datax')
        self.python_bin = python_bin
        self.xcom_push_flag = xcom_push
        self.env = env
        self.output_encoding = output_encoding
        self.sub_process = None
    
    def execute(self, context: Any) -> str | None:
        """执行 DataX 任务"""
        self.log.info("DataX Home: %s", self.datax_home)
        
        # 准备环境变量
        env = os.environ.copy()
        if self.env:
            env.update(self.env)
        
        # 获取 DAG 文件所在目录（用于解析相对路径）
        dag_dir = None
        if context.get('dag'):
            dag_file = getattr(context['dag'], 'fileloc', None)
            if dag_file:
                dag_dir = os.path.dirname(dag_file)
        
        # 加载 JSON 配置
        config_content = self._load_config(dag_dir)
        
        # 填充连接参数
        config_content = self._fill_connection_params(config_content)
        
        # 创建临时配置文件
        with tempfile.NamedTemporaryFile(
            mode='w',
            suffix='.json',
            prefix=f'datax_{self.task_id}_',
            delete=False
        ) as f:
            f.write(config_content)
            temp_config_path = f.name
        
        try:
            self.log.info("临时配置文件: %s", temp_config_path)
            self.log.info("配置内容:\n%s", self._mask_sensitive_info(config_content))
            
            # 构建 DataX 命令
            datax_py = os.path.join(self.datax_home, 'bin', 'datax.py')
            cmd = [self.python_bin, datax_py, temp_config_path]
            
            self.log.info("执行命令: %s", ' '.join(cmd))
            
            # 执行 DataX
            def pre_exec():
                os.setsid()
                for sig in ('SIGPIPE', 'SIGXFZ', 'SIGXFSZ'):
                    if hasattr(signal, sig):
                        signal.signal(getattr(signal, sig), signal.SIG_DFL)
            
            self.sub_process = Popen(
                cmd,
                stdout=PIPE,
                stderr=STDOUT,
                env=env,
                preexec_fn=pre_exec
            )
            
            # 读取输出
            lines = []
            last_line = ''
            error_count = 0
            
            for line in iter(self.sub_process.stdout.readline, b''):
                decoded_line = line.decode(self.output_encoding).rstrip()
                lines.append(decoded_line)
                last_line = decoded_line
                self.log.info(decoded_line)
                
                # 检查错误计数
                if '读写失败总数' in decoded_line or 'totalErrorRecords' in decoded_line:
                    match = re.search(r'\d+', decoded_line)
                    if match:
                        error_count = int(match.group())
            
            self.sub_process.wait()
            return_code = self.sub_process.returncode
            
            self.log.info("DataX 退出码: %s", return_code)
            
            if return_code != 0:
                raise AirflowException(f"DataX 执行失败，退出码: {return_code}")
            
            if error_count > 0:
                raise AirflowException(f"DataX 数据传输存在 {error_count} 条错误记录")
            
            if self.xcom_push_flag:
                return last_line
            
            return None
            
        finally:
            # 清理临时文件
            if os.path.exists(temp_config_path):
                os.remove(temp_config_path)
    
    def on_kill(self):
        """任务被终止时的处理"""
        self.log.info("正在终止 DataX 进程...")
        if self.sub_process and hasattr(self.sub_process, 'pid'):
            os.killpg(os.getpgid(self.sub_process.pid), signal.SIGTERM)
    
    def _load_config(self, dag_dir: str | None = None) -> str:
        """加载 JSON 配置
        
        :param dag_dir: DAG 文件所在目录，用于解析相对路径
        """
        config_path = self.json_config
        
        # 如果不是绝对路径，尝试相对于 DAG 文件目录查找
        if not os.path.isabs(config_path) and dag_dir:
            config_path = os.path.join(dag_dir, config_path)
        
        # 如果是文件路径，读取文件内容
        if os.path.isfile(config_path):
            self.log.info("从文件加载配置: %s", config_path)
            with open(config_path, 'r', encoding='utf-8') as f:
                return f.read()
        
        # 否则认为是 JSON 字符串
        return self.json_config
    
    def _fill_connection_params(self, config_content: str) -> str:
        """
        根据 connId 填充连接参数
        
        在 reader/writer 的 parameter 中如果有 connId 字段，
        自动从 Airflow Connection 获取连接信息并填充。
        """
        config = json.loads(config_content)
        
        for content in config.get('job', {}).get('content', []):
            # 处理 Reader
            reader_param = content.get('reader', {}).get('parameter', {})
            if 'connId' in reader_param:
                conn_id = reader_param.pop('connId')
                self._fill_param_from_connection(reader_param, conn_id, is_reader=True)
            
            # 处理 Writer
            writer_param = content.get('writer', {}).get('parameter', {})
            if 'connId' in writer_param:
                conn_id = writer_param.pop('connId')
                self._fill_param_from_connection(writer_param, conn_id, is_reader=False)
        
        return json.dumps(config, ensure_ascii=False, indent=2)
    
    def _fill_param_from_connection(
        self,
        param: dict,
        conn_id: str,
        is_reader: bool
    ) -> None:
        """从 Airflow Connection 填充参数"""
        self.log.info("从 Connection '%s' 填充参数", conn_id)
        
        conn = BaseHook.get_connection(conn_id)
        
        # 填充用户名和密码
        param['username'] = conn.login
        param['password'] = conn.password
        
        # 构建 JDBC URL
        jdbc_url = self._build_jdbc_url(conn)
        
        # 填充连接信息
        if 'connection' in param and param['connection']:
            if is_reader:
                # Reader 使用列表格式的 jdbcUrl
                param['connection'][0]['jdbcUrl'] = [jdbc_url]
            else:
                # Writer 使用字符串格式的 jdbcUrl
                param['connection'][0]['jdbcUrl'] = jdbc_url
        else:
            if is_reader:
                param['connection'] = [{'jdbcUrl': [jdbc_url]}]
            else:
                param['connection'] = [{'jdbcUrl': jdbc_url}]
        
        self.log.info("JDBC URL: %s", jdbc_url)
    
    def _build_jdbc_url(self, conn) -> str:
        """构建 JDBC URL"""
        # 获取连接类型，映射到 JDBC 类型
        conn_type = conn.conn_type or 'mysql'
        jdbc_type_map = {
            'mysql': 'mysql',
            'postgres': 'postgresql',
            'postgresql': 'postgresql',
            'oracle': 'oracle:thin',
            'mssql': 'sqlserver',
            'sqlserver': 'sqlserver',
        }
        jdbc_type = jdbc_type_map.get(conn_type, conn_type)
        
        # 基础 URL
        jdbc_url = f"jdbc:{jdbc_type}://{conn.host}:{conn.port or 3306}/{conn.schema or ''}"
        
        # 添加额外参数
        extra_params = conn.extra_dejson or {}
        if extra_params:
            params_str = '&'.join(f"{k}={v}" for k, v in extra_params.items())
            jdbc_url = f"{jdbc_url}?{params_str}"
        
        return jdbc_url
    
    def _mask_sensitive_info(self, config_content: str) -> str:
        """遮蔽敏感信息用于日志输出"""
        config = json.loads(config_content)
        
        for content in config.get('job', {}).get('content', []):
            for key in ('reader', 'writer'):
                param = content.get(key, {}).get('parameter', {})
                if 'password' in param:
                    param['password'] = '******'
        
        return json.dumps(config, ensure_ascii=False, indent=2)
