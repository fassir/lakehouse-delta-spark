"""
DAG: ibge_silver_transform_dag
Descrição: Orquestra as transformações da camada Silver do lakehouse IBGE.
           Lê dados Bronze (Delta Lake no MinIO), aplica limpeza, padronização
           e enriquecimento, e persiste resultados na camada Silver (Delta Lake).
Schedule: None (triggered pelo ibge_bronze_ingestion_dag)
Tags: ['silver', 'transform', 'spark', 'delta-lake']

Pipeline:
    run_silver_transform
           │
    validate_silver_ge
           │
    silver_quality_report
           │
    trigger_gold_dag
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta

import great_expectations as gx
import pandas as pd
import s3fs

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=3),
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

# Caminho esperado para o relatório de qualidade gerado pelo job Spark Silver
# (Delta table escrita via write_quality_report em ibge_silver_transform.py)
SILVER_QUALITY_BUCKET = "ibge-silver"
SILVER_QUALITY_REPORT_PATH = "_quality/reports/"

# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------


def validate_silver_ge(**context) -> None:
    """Executa o checkpoint do Great Expectations para validar a camada Silver.

    Conecta ao contexto GE em /opt/airflow/great_expectations e dispara o
    checkpoint 'silver_transform_checkpoint'.

    Raises:
        AirflowException: Se o checkpoint retornar result.success == False ou
                          se ocorrer qualquer erro durante a execução.
    """
    log.info("Iniciando validação Great Expectations — checkpoint: silver_transform_checkpoint")
    try:
        ge_context = gx.get_context(project_root_dir="/opt/airflow/great_expectations")
        result = ge_context.run_checkpoint(checkpoint_name="silver_transform_checkpoint")
    except Exception as exc:
        raise AirflowException(
            f"Erro ao executar checkpoint Great Expectations (silver): {exc}"
        ) from exc

    if not result.success:
        raise AirflowException(
            f"Great Expectations Silver validation failed: {result}"
        )

    log.info("Validação Silver aprovada pelo Great Expectations.")


def silver_quality_report(**context) -> None:
    """Lê o relatório de qualidade gerado pelo job Spark Silver no MinIO e loga as métricas.

    Métricas esperadas no relatório JSON:
        - quality_score  (float 0–100)
        - null_counts    (dict dataset -> contagem de nulos)
        - total_records  (int)

    O relatório é publicado via XCom para tasks downstream (ex.: alertas).

    Raises:
        AirflowException: Se o arquivo de relatório não existir ou tiver formato inválido.
    """
    run_id: str = context["run_id"]
    ds: str = context["ds"]

    log.info(
        "Lendo relatório de qualidade Silver | path=s3://%s/%s",
        SILVER_QUALITY_BUCKET, SILVER_QUALITY_REPORT_PATH,
    )

    s3_filesystem = s3fs.S3FileSystem(
        anon=False,
        key=MINIO_ACCESS_KEY,
        secret=MINIO_SECRET_KEY,
        client_kwargs={"endpoint_url": MINIO_ENDPOINT},
    )

    try:
        df = pd.read_parquet(
            f"s3://{SILVER_QUALITY_BUCKET}/{SILVER_QUALITY_REPORT_PATH}",
            filesystem=s3_filesystem,
        )
        if df.empty:
            raise AirflowException(
                f"Relatório de qualidade vazio: s3://{SILVER_QUALITY_BUCKET}/{SILVER_QUALITY_REPORT_PATH}"
            )
        latest_row = df.sort_values("reported_at").iloc[-1]
        report: dict = json.loads(latest_row["report_json"])
    except AirflowException:
        raise
    except json.JSONDecodeError as exc:
        raise AirflowException(
            f"Relatório de qualidade Silver com formato JSON inválido: {exc}"
        ) from exc
    except Exception as exc:
        raise AirflowException(
            f"Falha ao ler relatório de qualidade Silver: {exc}"
        ) from exc

    quality_score = report.get("quality_score", "N/A")
    null_counts = report.get("null_counts", {})
    total_records = report.get("total_records", "N/A")

    log.info(
        "Relatório Silver | quality_score=%.2f | total_records=%s | null_counts=%s",
        quality_score if isinstance(quality_score, (int, float)) else 0.0,
        total_records,
        null_counts,
    )

    report_summary = {
        "quality_score": quality_score,
        "null_counts": null_counts,
        "total_records": total_records,
        "run_id": run_id,
        "ds": ds,
    }

    context["ti"].xcom_push(key="silver_quality_report", value=report_summary)
    log.info("Métricas de qualidade Silver publicadas via XCom.")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ibge_silver_transform_dag",
    description=(
        "Transforma dados Bronze IBGE para a camada Silver: limpeza, "
        "padronização e enriquecimento no Delta Lake (MinIO)."
    ),
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["silver", "transform", "spark", "delta-lake"],
) as dag:

    # ------------------------------------------------------------------
    # Task 1 — Transformação Silver com Spark
    # ------------------------------------------------------------------
    t_run_silver_transform = SparkSubmitOperator(
        task_id="run_silver_transform",
        application="/opt/airflow/spark/jobs/ibge_silver_transform.py",
        conn_id="spark_default",
        application_args=[
            "--dag-run-id", "{{ run_id }}",
            "--reference-date", "{{ dag_run.conf.get('reference_date', ds) }}",
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="ibge_silver_transform_{{ run_id }}",
        doc_md=(
            "Executa ibge_silver_transform.py via SparkSubmitOperator. "
            "Lê Bronze Delta tables e persiste Silver Delta tables no MinIO."
        ),
    )

    # ------------------------------------------------------------------
    # Task 2 — Validação Silver com Great Expectations
    # ------------------------------------------------------------------
    t_validate_silver_ge = PythonOperator(
        task_id="validate_silver_ge",
        python_callable=validate_silver_ge,
        doc_md=(
            "Executa silver_transform_checkpoint no Great Expectations 0.18. "
            "Falha a task se qualquer expectativa não for satisfeita."
        ),
    )

    # ------------------------------------------------------------------
    # Task 3 — Relatório de qualidade Silver
    # ------------------------------------------------------------------
    t_silver_quality_report = PythonOperator(
        task_id="silver_quality_report",
        python_callable=silver_quality_report,
        doc_md=(
            "Lê quality_report.json gerado pelo job Spark e loga métricas: "
            "quality_score, null_counts, total_records. Publica via XCom."
        ),
    )

    # ------------------------------------------------------------------
    # Task 4 — Disparar Gold DAG
    # ------------------------------------------------------------------
    t_trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_dag",
        trigger_dag_id="ibge_gold_transform_dag",
        conf={
            "triggered_by": "{{ run_id }}",
            "reference_date": "{{ dag_run.conf.get('reference_date', ds) }}",
        },
        wait_for_completion=False,
        doc_md="Dispara ibge_gold_transform_dag passando run_id e reference_date.",
    )

    # ------------------------------------------------------------------
    # Dependências
    # ------------------------------------------------------------------
    t_run_silver_transform >> t_validate_silver_ge >> t_silver_quality_report >> t_trigger_gold
