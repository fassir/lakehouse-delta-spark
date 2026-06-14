"""
DAG: ibge_delta_maintenance_dag
Descrição: Manutenção semanal das Delta tables do lakehouse IBGE.
           Executa VACUUM, OPTIMIZE e compactação de small files em todas
           as camadas (Bronze, Silver, Gold) para garantir performance e
           economizar espaço de armazenamento no MinIO.
Schedule: "0 2 * * 0"  (Domingo 02:00 UTC)
Tags: ['maintenance', 'delta-lake', 'admin']

Pipeline:
    list_delta_tables
           │
    ┌──────┼──────┐
  vacuum  vacuum vacuum
  bronze silver  gold
    └──────┴──────┘
           │
    compact_small_files
           │
    generate_delta_health_report
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta
from typing import Any

import boto3

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=6),
    "email_on_failure": False,
    "email_on_retry": False,
}

# ---------------------------------------------------------------------------
# Spark / MinIO shared configuration
# ---------------------------------------------------------------------------

SPARK_DELTA_CONF = {
    "spark.master": "spark://spark-master:7077",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin123",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
}

SPARK_PACKAGES = (
    "io.delta:delta-spark_2.12:3.1.0,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"

VACUUM_RETENTION_HOURS = 168  # 7 dias

# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------


def list_delta_tables(**context) -> list[dict[str, str]]:
    """Lista todos os paths Delta tables no MinIO verificando presença de _delta_log/.

    Percorre todos os prefixos de primeiro nível dentro das camadas bronze/,
    silver/ e gold/ no bucket lakehouse e verifica se possuem subdiretório
    _delta_log/ (indicativo de Delta table).

    Returns:
        Lista de dicts com 'layer', 'prefix' e 's3a_path' de cada Delta table.

    Raises:
        AirflowException: Se não for possível listar objetos no MinIO.
    """
    log.info("Listando Delta tables nos buckets ibge-bronze, ibge-silver, ibge-gold")

    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    delta_tables: list[dict[str, str]] = []

    for layer in ["bronze", "silver", "gold"]:
        bucket = f"ibge-{layer}"
        try:
            # Lista subdiretórios (datasets) dentro do bucket da camada
            resp = s3_client.list_objects_v2(
                Bucket=bucket, Prefix="", Delimiter="/"
            )
            common_prefixes = [
                cp["Prefix"] for cp in resp.get("CommonPrefixes", [])
            ]
        except Exception as exc:
            raise AirflowException(
                f"Falha ao listar objetos no MinIO (camada {layer}): {exc}"
            ) from exc

        for prefix in common_prefixes:
            # Verifica existência de _delta_log/
            delta_log_prefix = f"{prefix}_delta_log/"
            try:
                check = s3_client.list_objects_v2(
                    Bucket=bucket,
                    Prefix=delta_log_prefix,
                    MaxKeys=1,
                )
                if check.get("KeyCount", 0) > 0:
                    s3a_path = f"s3a://{bucket}/{prefix}"
                    delta_tables.append(
                        {"layer": layer, "bucket": bucket, "prefix": prefix, "s3a_path": s3a_path}
                    )
                    log.info("Delta table encontrada: %s", s3a_path)
            except Exception as exc:
                log.warning(
                    "Não foi possível verificar _delta_log/ em %s: %s", prefix, exc
                )

    log.info("Total de Delta tables encontradas: %d", len(delta_tables))
    context["ti"].xcom_push(key="delta_tables", value=delta_tables)
    return delta_tables


def generate_delta_health_report(**context) -> None:
    """Lê o histórico de cada Delta table e gera um relatório de saúde.

    Para cada Delta table registrada via XCom (list_delta_tables), coleta:
        - Número de versões (arquivos em _delta_log/*.json)
        - Número de arquivos de dados (.parquet)
        - Tamanho total em bytes

    O relatório é salvo no MinIO em maintenance/delta_health_report.json e
    também publicado via XCom.

    Raises:
        AirflowException: Se não for possível gerar o relatório.
    """
    delta_tables: list[dict] = context["ti"].xcom_pull(
        task_ids="list_delta_tables", key="delta_tables"
    ) or []

    if not delta_tables:
        log.warning("Nenhuma Delta table registrada via XCom. Relatório vazio.")
        return

    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    health_report: list[dict[str, Any]] = []

    for table in delta_tables:
        prefix = table["prefix"]
        layer = table["layer"]
        bucket = table["bucket"]
        table_entry: dict[str, Any] = {
            "layer": layer,
            "prefix": prefix,
            "s3a_path": table["s3a_path"],
            "versions": 0,
            "parquet_files": 0,
            "total_size_bytes": 0,
        }

        try:
            paginator = s3_client.get_paginator("list_objects_v2")

            # Contar versões no _delta_log (arquivos .json excluindo checkpoints)
            delta_log_pages = paginator.paginate(
                Bucket=bucket, Prefix=f"{prefix}_delta_log/"
            )
            version_count = sum(
                1
                for page in delta_log_pages
                for obj in page.get("Contents", [])
                if obj["Key"].endswith(".json")
            )
            table_entry["versions"] = version_count

            # Contar arquivos Parquet e tamanho total
            data_pages = paginator.paginate(
                Bucket=bucket, Prefix=prefix
            )
            parquet_count = 0
            total_bytes = 0
            for page in data_pages:
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith(".parquet"):
                        parquet_count += 1
                        total_bytes += obj.get("Size", 0)
            table_entry["parquet_files"] = parquet_count
            table_entry["total_size_bytes"] = total_bytes
            table_entry["total_size_mb"] = round(total_bytes / (1024 * 1024), 2)

        except Exception as exc:
            log.warning("Falha ao coletar métricas para %s: %s", prefix, exc)
            table_entry["error"] = str(exc)

        health_report.append(table_entry)
        log.info(
            "Delta table %s | versões=%d | parquet=%d | tamanho=%.2f MB",
            prefix,
            table_entry["versions"],
            table_entry["parquet_files"],
            table_entry.get("total_size_mb", 0.0),
        )

    report_payload = {
        "generated_at": context["ds"],
        "run_id": context["run_id"],
        "total_tables": len(health_report),
        "tables": health_report,
    }

    report_json = json.dumps(report_payload, indent=2, default=str)

    try:
        s3_client.put_object(
            Bucket="ibge-gold",
            Key="maintenance/delta_health_report.json",
            Body=report_json.encode("utf-8"),
            ContentType="application/json",
        )
        log.info(
            "Relatório salvo em s3://%s/maintenance/delta_health_report.json",
            "ibge-gold",
        )
    except Exception as exc:
        log.warning("Não foi possível salvar relatório no MinIO: %s", exc)

    context["ti"].xcom_push(key="delta_health_report", value=report_payload)
    log.info("Relatório de saúde Delta gerado: %d tabelas analisadas.", len(health_report))


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ibge_delta_maintenance_dag",
    description=(
        "Manutenção semanal das Delta tables do lakehouse IBGE: VACUUM, OPTIMIZE "
        "e compactação de small files nas camadas Bronze, Silver e Gold."
    ),
    schedule_interval="0 2 * * 0",
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["maintenance", "delta-lake", "admin"],
) as dag:

    # ------------------------------------------------------------------
    # Task 1 — Listar Delta tables no MinIO
    # ------------------------------------------------------------------
    t_list_delta_tables = PythonOperator(
        task_id="list_delta_tables",
        python_callable=list_delta_tables,
        doc_md=(
            "Lista todos os paths Delta tables no bucket MinIO verificando "
            "presença de _delta_log/. Publica lista via XCom."
        ),
    )

    # ------------------------------------------------------------------
    # Task 2 — VACUUM Bronze
    # ------------------------------------------------------------------
    t_vacuum_bronze = SparkSubmitOperator(
        task_id="vacuum_bronze_tables",
        application="/opt/airflow/spark/jobs/delta_vacuum.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "bronze",
            "--retention-hours", str(VACUUM_RETENTION_HOURS),
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="1g",
        total_executor_cores=2,
        name="delta_vacuum_bronze_{{ run_id }}",
        doc_md=f"VACUUM nas Delta tables Bronze com retenção de {VACUUM_RETENTION_HOURS}h.",
    )

    # ------------------------------------------------------------------
    # Task 3 — VACUUM Silver
    # ------------------------------------------------------------------
    t_vacuum_silver = SparkSubmitOperator(
        task_id="vacuum_silver_tables",
        application="/opt/airflow/spark/jobs/delta_vacuum.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "silver",
            "--retention-hours", str(VACUUM_RETENTION_HOURS),
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="1g",
        total_executor_cores=2,
        name="delta_vacuum_silver_{{ run_id }}",
        doc_md=f"VACUUM nas Delta tables Silver com retenção de {VACUUM_RETENTION_HOURS}h.",
    )

    # ------------------------------------------------------------------
    # Task 4 — VACUUM + OPTIMIZE Gold
    # ------------------------------------------------------------------
    t_vacuum_gold = SparkSubmitOperator(
        task_id="vacuum_gold_tables",
        application="/opt/airflow/spark/jobs/delta_vacuum.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "gold",
            "--retention-hours", str(VACUUM_RETENTION_HOURS),
            "--optimize",
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="delta_vacuum_gold_{{ run_id }}",
        doc_md=(
            f"VACUUM + OPTIMIZE nas Delta tables Gold com retenção de {VACUUM_RETENTION_HOURS}h. "
            "Gold recebe OPTIMIZE adicional pela maior frequência de consultas."
        ),
    )

    # ------------------------------------------------------------------
    # Task 5 — Compactação de small files (OPTIMIZE em todas as camadas)
    # ------------------------------------------------------------------
    t_compact_small_files = SparkSubmitOperator(
        task_id="compact_small_files",
        application="/opt/airflow/spark/jobs/delta_compact.py",
        conn_id="spark_default",
        application_args=[
            "--layers", "bronze,silver,gold",
        ],
        conf={
            **SPARK_DELTA_CONF,
            # Ajuste de configurações para compactação
            "spark.sql.files.maxRecordsPerFile": "1000000",
            "spark.databricks.delta.optimize.minFileSize": "134217728",  # 128 MB
            "spark.databricks.delta.optimize.maxFileSize": "1073741824",  # 1 GB
        },
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="delta_compact_all_{{ run_id }}",
        doc_md=(
            "Executa OPTIMIZE em todas as camadas para compactar small files. "
            "Alvo: arquivos entre 128 MB e 1 GB."
        ),
    )

    # ------------------------------------------------------------------
    # Task 6 — Gerar relatório de saúde das Delta tables
    # ------------------------------------------------------------------
    t_health_report = PythonOperator(
        task_id="generate_delta_health_report",
        python_callable=generate_delta_health_report,
        doc_md=(
            "Lê histórico de cada Delta table e gera relatório de saúde: "
            "versões, arquivos e tamanho. Salva em MinIO maintenance/ e via XCom."
        ),
    )

    # ------------------------------------------------------------------
    # Dependências
    # ------------------------------------------------------------------
    t_list_delta_tables >> [t_vacuum_bronze, t_vacuum_silver, t_vacuum_gold]
    [t_vacuum_bronze, t_vacuum_silver, t_vacuum_gold] >> t_compact_small_files
    t_compact_small_files >> t_health_report
