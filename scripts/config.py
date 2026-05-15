# Configurações gerais e constantes do pipeline medalhão.
import os, sys
from pathlib import Path
from enum import Enum
from dataclasses import dataclass

HADOOP_HOME_DEFAULT = "C:/hadoop" if os.name == 'nt' else "/usr/local/hadoop"
os.environ["HADOOP_HOME"] = os.getenv("HADOOP_HOME", HADOOP_HOME_DEFAULT)
if os.name == 'nt':
    os.environ["PATH"] = os.path.join(os.environ["HADOOP_HOME"], "bin") + ";" + os.environ.get("PATH", "")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

class Environment(Enum):
    DEV = "dev"
    TEST = "test"
    PROD = "prod"

class LogLevel(Enum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"

CURRENT_ENV = Environment(os.getenv("PIPELINE_ENV", "dev").lower())
BASE_DIR = Path(__file__).parent.parent
DATA_DIR = BASE_DIR / "dados"
CAMADAS_DIR = BASE_DIR / "camadas"
LOGS_DIR = BASE_DIR / "logs"
SCRIPTS_DIR = BASE_DIR / "scripts"
DOCS_DIR = BASE_DIR / "docs"
for directory in [LOGS_DIR, CAMADAS_DIR / "bronze", CAMADAS_DIR / "silver", CAMADAS_DIR / "gold"]:
    directory.mkdir(parents=True, exist_ok=True)

BRONZE_PATH = CAMADAS_DIR / "bronze"
BRONZE_PARQUET = BRONZE_PATH / "parquet"
BRONZE_CHECKPOINT = BRONZE_PATH / "_checkpoint"

SILVER_PATH = CAMADAS_DIR / "silver"
SILVER_PARQUET = SILVER_PATH / "parquet"
SILVER_CHECKPOINT = SILVER_PATH / "_checkpoint"

GOLD_PATH = CAMADAS_DIR / "gold"
GOLD_QUERIES = {
    "top_operadoras": GOLD_PATH / "top_5_operadoras",
    "faixa_etaria_top": GOLD_PATH / "faixa_etaria_top",
    "municipios": GOLD_PATH / "beneficiarios_por_municipio",
    "resumo_executivo": GOLD_PATH / "resumo_executivo"
}
RAW_DATA_PATH = DATA_DIR / "pda-024-icb-SP-2025_08.csv"
LOG_PATH = LOGS_DIR / "pipeline_execution.log"
LOG_LEVEL = LogLevel(os.getenv("LOG_LEVEL", "INFO").upper())
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - [%(funcName)s:%(lineno)d] - %(message)s"
EXECUTION_METADATA_PATH = LOGS_DIR / "execution_metadata.json"
DATA_QUALITY_REPORT = LOGS_DIR / "data_quality_report.json"
SPARK_APP_NAME = "Pipeline_ANS_Medalhao"
SPARK_VERSION = "3.3.0"

SPARK_CONFIG_BASE = {
    "spark.app.name": SPARK_APP_NAME,
    "spark.sql.shuffle.partitions": "8",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.parquet.compression.codec": "gzip",
    "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs": "false",
    "spark.sql.legacy.setCommandRejectsSparkCoreConfs": "false",
    "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
    "spark.hadoop.fs.file.impl": "org.apache.hadoop.fs.RawLocalFileSystem",
    "spark.driver.host": "127.0.0.1",
    "spark.speculation": "false",
    "spark.sql.parquet.fs.optimized.committer.optimization-enabled": "false",
    "spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored": "true",
    "spark.sql.sources.commitProtocolClass": "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol",
    "spark.sql.parquet.enableVectorizedReader": "false",
    "spark.sql.parquet.compression.codec": "gzip",
    "spark.hadoop.fs.permissions.umask-mode": "000",
    "spark.sql.sources.parallelPartitionDiscovery.parallelism": "1"
}

SPARK_CONFIG_ENV = {
    Environment.DEV: {
        "spark.driver.memory": "2g",
        "spark.executor.memory": "2g",
        "spark.cores.max": "4",
        "spark.sql.shuffle.partitions": "4",
    },
    Environment.TEST: {
        "spark.driver.memory": "4g",
        "spark.executor.memory": "4g",
        "spark.cores.max": "8",
        "spark.sql.shuffle.partitions": "8",
    },
    Environment.PROD: {
        "spark.driver.memory": "8g",
        "spark.executor.memory": "8g",
        "spark.cores.max": "16",
        "spark.sql.shuffle.partitions": "32",
        "spark.sql.optimizer.maxIterations": "100",
    },
}
SPARK_CONFIG = {**SPARK_CONFIG_BASE, **SPARK_CONFIG_ENV[CURRENT_ENV]}
COLUMN_MAPPING = {
}

EXPECTED_SCHEMA = {
    "operadora": "string",
    "beneficiarios_ativos": "long",
    "faixa_etaria": "string",
    "municipio": "string",
    "segmento": "string",
    "abrangencia": "string",
}

CRITICAL_COLUMNS = ["operadora", "municipio", "beneficiarios_ativos"]
CSV_READ_OPTIONS = {
    "header": "true",
    "inferSchema": "false",
    "encoding": "ISO-8859-1",
    "delimiter": ";",
    "quote": "\"",
    "multiLine": "true",
}

PARQUET_WRITE_OPTIONS = {
    "mode": "overwrite",
    "compression": "gzip",
}

CSV_WRITE_OPTIONS = {
    "mode": "overwrite",
    "header": "true",
    "encoding": "UTF-8",
}
QUALITY_RULES = {
    "beneficiarios_ativos": {
        "type": "numeric",
        "min_value": 0,
        "max_value": 1_000_000,
        "allow_null": False,
    },
    "operadora": {
        "type": "string",
        "allow_null": False,
        "min_length": 3,
    },
    "municipio": {
        "type": "string",
        "allow_null": False,
    },
    "faixa_etaria": {
        "type": "string",
        "allow_null": True,
    },
}
QUALITY_THRESHOLDS = {
    "null_percentage_warning": 5.0,
    "row_count_deviation": 10.0,
}

MASKING_RULES = {
    "municipio": False,
    "operadora": False,
}
TOP_N_OPERADORAS = 5
TOP_N_MUNICIPIOS = 100
TOP_N_FAIXA_ETARIA = 10

PARTITION_COLUMNS = ["municipio"]
SAMPLE_SIZE = 10000
SAMPLE_FRACTION = 0.1
MAX_RETRIES = 3
RETRY_DELAY_SECONDS = 5
SPARK_SESSION_TIMEOUT = 300
QUERY_TIMEOUT = 600
PIPELINE_VERSION = "1.0.0"
DATA_SCHEMA_VERSION = "1.0"
EXECUTION_ID_FORMAT = "%Y%m%d_%H%M%S"

if __name__ != "__main__":
    print(f"✅ Configurações carregadas")
    print(f"   📍 Ambiente: {CURRENT_ENV.value.upper()}")
    print(f"   📂 Base: {BASE_DIR}")
    print(f"   🔍 Log Level: {LOG_LEVEL.value}")
    print(f"   ⚙️  Spark Partitions: {SPARK_CONFIG['spark.sql.shuffle.partitions']}")