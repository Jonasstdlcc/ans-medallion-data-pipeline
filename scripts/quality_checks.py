# Framework para validação de qualidade de dados nas camadas do pipeline.
import logging
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Any, Optional
from enum import Enum
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, count, when, isnan, isnull, min as spark_min, max as spark_max,
    stddev, avg, countDistinct
)

logger = logging.getLogger(__name__)
class CheckStatus(Enum):
    """Estados possíveis de um check"""
    PASS = "PASS"
    WARNING = "WARNING"
    FAIL = "FAIL"


class DataQualityChecker:
    def __init__(self, spark: SparkSession, df: DataFrame, stage_name: str):
        self.spark = spark
        self.df = df
        self.stage_name = stage_name
        self.results = []
        self.start_time = datetime.now()
        logger.info(f"🔍 Iniciando Data Quality Checks para {stage_name}")

    def check_not_null(self, column_name: str) -> CheckStatus:
        try:
            null_count = self.df.filter(col(column_name).isNull()).count()
            total_rows = self.df.count()
            null_percentage = (null_count / total_rows * 100) if total_rows > 0 else 0
            
            status = CheckStatus.PASS if null_count == 0 else CheckStatus.FAIL
            
            self.results.append({
                "stage": self.stage_name,
                "check": f"not_null_{column_name}",
                "status": status.value,
                "expected": "0 nulls",
                "actual": f"{null_count} ({null_percentage:.2f}%)",
                "severity": "HIGH"
            })
            
            logger.info(f"  ✓ Check not_null[{column_name}]: {status.value} ({null_percentage:.2f}% nulos)")
            return status
        except Exception as e:
            logger.error(f"  ✗ Erro em check_not_null[{column_name}]: {str(e)}")
            return CheckStatus.FAIL

    def check_no_negatives(self, column_name: str) -> CheckStatus:
        try:
            negative_count = self.df.filter(col(column_name) < 0).count()
            status = CheckStatus.PASS if negative_count == 0 else CheckStatus.WARNING
            
            self.results.append({
                "stage": self.stage_name,
                "check": f"no_negatives_{column_name}",
                "status": status.value,
                "expected": "0 negatives",
                "actual": str(negative_count),
                "severity": "MEDIUM"
            })
            
            logger.info(f"  ✓ Check no_negatives[{column_name}]: {status.value}")
            return status
        except Exception as e:
            logger.error(f"  ✗ Erro em check_no_negatives[{column_name}]: {str(e)}")
            return CheckStatus.FAIL

    def check_row_count(self, expected_count: Optional[int] = None) -> CheckStatus:
        try:
            actual_count = self.df.count()
            
            if expected_count is None:
                status = CheckStatus.PASS
                message = f"contagem = {actual_count:,}"
            else:
                status = CheckStatus.PASS if actual_count == expected_count else CheckStatus.WARNING
                message = f"esperado: {expected_count:,}, atual: {actual_count:,}"
            
            self.results.append({
                "stage": self.stage_name,
                "check": "row_count",
                "status": status.value,
                "expected": str(expected_count) if expected_count else "N/A",
                "actual": str(actual_count),
                "severity": "HIGH"
            })
            
            logger.info(f"  ✓ Check row_count: {status.value} ({message})")
            return status
        except Exception as e:
            logger.error(f"  ✗ Erro em check_row_count: {str(e)}")
            return CheckStatus.FAIL

    def check_column_exists(self, column_name: str) -> CheckStatus:
        exists = column_name in self.df.columns
        status = CheckStatus.PASS if exists else CheckStatus.FAIL
        
        self.results.append({
            "stage": self.stage_name,
            "check": f"column_exists_{column_name}",
            "status": status.value,
            "expected": "coluna existente",
            "actual": "existe" if exists else "NÃO ENCONTRADA",
            "severity": "CRITICAL"
        })
        
        logger.info(f"  ✓ Check column_exists[{column_name}]: {status.value}")
        return status

    def check_duplicate_rows(self) -> CheckStatus:
        """
        Verificar linhas duplicadas.
        
        Returns:
            CheckStatus: PASS se sem duplicatas
        """
        try:
            total = self.df.count()
            distinct = self.df.distinct().count()
            duplicates = total - distinct
            
            status = CheckStatus.PASS if duplicates == 0 else CheckStatus.WARNING
            
            self.results.append({
                "stage": self.stage_name,
                "check": "duplicate_rows",
                "status": status.value,
                "expected": "0 duplicates",
                "actual": f"{duplicates} ({(duplicates/total*100 if total > 0 else 0):.2f}%)",
                "severity": "MEDIUM"
            })
            
            logger.info(f"  ✓ Check duplicate_rows: {status.value}")
            return status
        except Exception as e:
            logger.error(f"  ✗ Erro em check_duplicate_rows: {str(e)}")
            return CheckStatus.FAIL

    def check_column_values(
        self,
        column_name: str,
        allowed_values: List[str]
    ) -> CheckStatus:
        try:
            invalid_count = self.df.filter(~col(column_name).isin(allowed_values)).count()
            status = CheckStatus.PASS if invalid_count == 0 else CheckStatus.FAIL
            
            self.results.append({
                "stage": self.stage_name,
                "check": f"valid_values_{column_name}",
                "status": status.value,
                "expected": f"valores em {allowed_values}",
                "actual": f"{invalid_count} valores inválidos",
                "severity": "HIGH"
            })
            
            logger.info(f"  ✓ Check valid_values[{column_name}]: {status.value}")
            return status
        except Exception as e:
            logger.error(f"  ✗ Erro em check_column_values[{column_name}]: {str(e)}")
            return CheckStatus.FAIL

    def get_column_stats(self, column_name: str) -> Dict[str, Any]:
        """
        Obter estatísticas descritivas de uma coluna.
        
        Args:
            column_name: Nome da coluna
            
        Returns:
            Dict com estatísticas
        """
        try:
            stats = self.df.select([
                count(col(column_name)).alias("count"),
                countDistinct(col(column_name)).alias("distinct"),
                spark_min(col(column_name)).alias("min"),
                spark_max(col(column_name)).alias("max"),
                avg(col(column_name)).alias("avg"),
                stddev(col(column_name)).alias("stddev"),
                count(when(col(column_name).isNull(), 1)).alias("nulls")
            ]).collect()[0]
            
            return {
                "column": column_name,
                "count": stats.count,
                "distinct": stats.distinct,
                "min": stats.min,
                "max": stats.max,
                "avg": round(stats.avg, 2) if stats.avg else None,
                "stddev": round(stats.stddev, 2) if stats.stddev else None,
                "nulls": stats.nulls,
            }
        except Exception as e:
            logger.warning(f"Erro ao obter stats de {column_name}: {str(e)}")
            return {"column": column_name, "error": str(e)}

    def log_report(self) -> List[Dict]:
        """
        Logar relatório de qualidade.
        
        Returns:
            List[Dict]: Lista de resultados
        """
        duration = (datetime.now() - self.start_time).total_seconds()
        
        logger.info(f"\n{'='*70}\n📊 RELATÓRIO DE QUALIDADE - {self.stage_name}\n{'='*70}")
        logger.info(f"⏱️ Duração: {duration:.2f}s")
        logger.info(f"{'─'*70}")

        status_count = {
            CheckStatus.PASS.value: 0,
            CheckStatus.WARNING.value: 0,
            CheckStatus.FAIL.value: 0
        }
        
        for result in self.results:
            status_count[result["status"]] += 1
            logger.info(f"{result['check']:<40} [{result['status']:<8}]")
            logger.info(f"   Expected: {result['expected']}")
            logger.info(f"   Actual:   {result['actual']}")
        
        logger.info(f"{'─'*70}")
        logger.info(f"Resumo: {status_count['PASS']} PASS | {status_count['WARNING']} WARNING | {status_count['FAIL']} FAIL")
        logger.info(f"{'='*70}\n")
        
        logger.info(f"Quality Report Summary: {status_count}")
        return self.results

    def get_report_json(self) -> str:
        """
        Obter relatório em formato JSON.
        
        Returns:
            str: JSON string do relatório
        """
        report = {
            "stage": self.stage_name,
            "timestamp": self.start_time.isoformat(),
            "duration_seconds": (datetime.now() - self.start_time).total_seconds(),
            "checks": self.results,
            "summary": {
                "total": len(self.results),
                "passed": sum(1 for r in self.results if r["status"] == "PASS"),
                "warnings": sum(1 for r in self.results if r["status"] == "WARNING"),
                "failed": sum(1 for r in self.results if r["status"] == "FAIL"),
            }
        }
        return json.dumps(report, indent=2, default=str, ensure_ascii=False)

    def save_report(self, output_path: Path) -> None:
        """
        Salvar relatório em arquivo JSON.
        
        Args:
            output_path: Caminho para salvar o relatório
        """
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(self.get_report_json())
        logger.info(f"💾 Relatório salvo em: {output_path}")