# Funções auxiliares para logging, timing e manipulação de arquivos.
import logging
import logging.handlers
import time
import functools
import json
from datetime import datetime
from pathlib import Path
from typing import Optional, List, Callable, Any
import sys
class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        if record.funcName and record.funcName != '<module>':
            log_data["function"] = record.funcName
            log_data["line"] = record.lineno

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_data, ensure_ascii=False)

class ConsoleFormatter(logging.Formatter):
    def format(self, record):
        date_fmt = '%Y-%m-%d %H:%M:%S'
        fmt = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        self._style._fmt = fmt
        self.datefmt = date_fmt
        return super().format(record)

def setup_logging(
    log_path: Path,
    log_level: str = "INFO",
    log_name: str = "pipeline_ans"
) -> logging.Logger:
    logger = logging.getLogger(log_name)
    logger.setLevel(getattr(logging, log_level.upper()))

    logger.handlers = []
    file_handler = logging.handlers.RotatingFileHandler(
        log_path,
        maxBytes=10_000_000,
        backupCount=5,
        encoding='utf-8'
    )
    file_handler.setLevel(getattr(logging, log_level.upper()))
    json_formatter = JSONFormatter()
    file_handler.setFormatter(json_formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, log_level.upper()))
    console_formatter = ConsoleFormatter()
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)
    
    return logger

logger = None
def get_logger(name: str = "pipeline_ans") -> logging.Logger:
    global logger
    if logger is None:
        logger = logging.getLogger(name)
    return logger
def timer(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        logger = get_logger()
        start = time.time()
        logger.info(f"🕐 Iniciando: {func.__name__}")
        try:
            result = func(*args, **kwargs)
            elapsed = time.time() - start
            logger.info(f"✅ {func.__name__} concluído em {elapsed:.2f}s")
            return result
        except Exception as e:
            elapsed = time.time() - start
            logger.error(f"❌ {func.__name__} falhou após {elapsed:.2f}s: {str(e)}")
            raise
    return wrapper

def retry(max_retries: int = 3, delay: int = 5, backoff: float = 2.0):
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            logger = get_logger()
            current_delay = delay
            
            for attempt in range(1, max_retries + 1):
                try:
                    logger.info(f"🔄 Tentativa {attempt}/{max_retries}: {func.__name__}")
                    return func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries:
                        logger.error(f"❌ Falha final após {max_retries} tentativas: {str(e)}")
                        raise
                    logger.warning(
                        f"⚠️  Tentativa {attempt} falhou. Retrying em {current_delay}s: {str(e)}"
                    )
                    time.sleep(current_delay)
                    current_delay *= backoff
        return wrapper
    return decorator

def log_execution(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        logger = get_logger()
        logger.debug(f"→ {func.__name__} chamado com args={args}, kwargs={kwargs}")
        try:
            result = func(*args, **kwargs)
            logger.debug(f"← {func.__name__} retornou: {result}")
            return result
        except Exception as e:
            logger.error(f"✗ {func.__name__} lançou exceção: {str(e)}", exc_info=True)
            raise
    return wrapper
def validate_paths(paths: List[Path]) -> None:
    logger = get_logger()
    for path in paths:
        if not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            logger.info(f"📁 Diretório criado: {path.parent}")
        logger.debug(f"✓ Caminho validado: {path}")

def get_execution_id() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")

def get_file_size(path: Path) -> str:
    if not path.exists():
        return "N/A"
    
    size_bytes = path.stat().st_size
    for unit in ['B', 'KB', 'MB', 'GB']:
        if size_bytes < 1024:
            return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} TB"

def save_metadata(metadata: dict, output_path: Path) -> None:
    logger = get_logger()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(metadata, f, indent=2, ensure_ascii=False, default=str)
    
    logger.info(f"💾 Metadados salvos em: {output_path}")

def load_metadata(input_path: Path) -> Optional[dict]:
    logger = get_logger()
    if not input_path.exists():
        logger.warning(f"⚠️  Arquivo de metadados não encontrado: {input_path}")
        return None
    
    with open(input_path, 'r', encoding='utf-8') as f:
        return json.load(f)

def log_header(title: str, char: str = "=") -> None:
    logger = get_logger()
    width = 70
    logger.info(f"\n{char * width}")
    logger.info(f"{title:^{width}}")
    logger.info(f"{char * width}\n")

def log_section(title: str) -> None:
    logger = get_logger()
    logger.info(f"\n{'─' * 60}\n📌 {title}\n{'─' * 60}")

class ExecutionContext:
    def __init__(self, operation_name: str):
        self.operation_name = operation_name
        self.logger = get_logger()
        self.start_time = None
        self.metrics = {}
    
    def __enter__(self):
        self.start_time = time.time()
        self.logger.info(f"▶️  Iniciando: {self.operation_name}")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        elapsed = time.time() - self.start_time
        
        if exc_type is not None:
            self.logger.error(
                f"❌ {self.operation_name} falhou após {elapsed:.2f}s: {exc_val}",
                exc_info=(exc_type, exc_val, exc_tb)
            )
        else:
            self.logger.info(f"✅ {self.operation_name} concluído em {elapsed:.2f}s")
            if self.metrics:
                self.logger.info(f"📊 Métricas: {self.metrics}")
        
        return False

    def log_metric(self, metric_name: str, value: Any) -> None:
        """Registrar métrica de execução"""
        self.metrics[metric_name] = value
        self.logger.debug(f"📈 {metric_name}: {value}")