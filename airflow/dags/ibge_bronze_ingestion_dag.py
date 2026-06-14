"""
DAG: ibge_bronze_ingestion_dag
Descrição: Orquestra a ingestão das APIs do IBGE para a camada Bronze (Delta Lake no MinIO).
Schedule: Mensal (1º dia do mês, 03:00 UTC)
Catchup: False (dados são atualizados anualmente pelo IBGE)

Pipeline:
    check_minio + check_ibge_api ──► create_metadata
                                          │
                              ┌───────────┼───────────┐───────────┐
                        ingest_local  ingest_pib  ingest_pop  ingest_alfa
                              └───────────┴───────────┴───────────┘
                                          │
                                   validate_bronze_ge
                                          │
                                log_ingestion_summary
                                          │
                                 trigger_silver_dag
"""

from __future__ import annotations

import logging
from datetime import timedelta

import boto3
import psycopg2
import great_expectations as gx

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.http import HttpSensor
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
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

PG_CONN = {
    "dbname": "ibge_dw",
    "host": "postgres",
    "port": 5432,
    "user": "airflow",
    "password": "airflow",
}

# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------


def check_minio_connectivity(**context) -> None:
    """Verifica se o MinIO está acessível listando os buckets via boto3.

    Raises:
        AirflowException: Se não conseguir conectar ao MinIO ou listar buckets.
    """
    log.info("Verificando conectividade com o MinIO em %s", MINIO_ENDPOINT)
    try:
        s3_client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
        )
        response = s3_client.list_buckets()
        buckets = [b["Name"] for b in response.get("Buckets", [])]
        log.info("MinIO acessível. Buckets encontrados: %s", buckets)
    except Exception as exc:
        raise AirflowException(
            f"Falha ao conectar ao MinIO ({MINIO_ENDPOINT}): {exc}"
        ) from exc


def create_bronze_metadata_table(**context) -> None:
    """Cria a tabela bronze.ingestion_log no PostgreSQL (ibge_dw) caso não exista.

    A tabela registra metadados de cada execução de ingestão para rastreabilidade
    e monitoramento do pipeline.
    """
    create_schema_sql = "CREATE SCHEMA IF NOT EXISTS bronze;"

    create_table_sql = """
        CREATE TABLE IF NOT EXISTS bronze.ingestion_log (
            id               BIGSERIAL    PRIMARY KEY,
            dataset_name     VARCHAR(100) NOT NULL,
            records_count    INTEGER,
            file_path        VARCHAR(500),
            duration_seconds DECIMAL(10, 2),
            ingested_at      TIMESTAMP    DEFAULT NOW(),
            dag_run_id       VARCHAR(255),
            status           VARCHAR(20)  DEFAULT 'success',
            error_message    TEXT
        );
    """

    log.info("Conectando ao PostgreSQL ibge_dw para criar bronze.ingestion_log")
    try:
        conn = psycopg2.connect(**PG_CONN)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(create_schema_sql)
            cur.execute(create_table_sql)
        conn.close()
        log.info("Tabela bronze.ingestion_log verificada/criada com sucesso.")
    except Exception as exc:
        raise AirflowException(
            f"Falha ao criar bronze.ingestion_log no PostgreSQL: {exc}"
        ) from exc


def validate_bronze_ge(**context) -> None:
    """Executa o checkpoint do Great Expectations para validar a camada Bronze.

    Utiliza o projeto GE configurado em /opt/airflow/great_expectations.

    Raises:
        AirflowException: Se a validação falhar (result.success == False).
    """
    log.info("Iniciando validação Great Expectations — checkpoint: bronze_ingestion_checkpoint")
    try:
        ge_context = gx.get_context(project_root_dir="/opt/airflow/great_expectations")
        result = ge_context.run_checkpoint(checkpoint_name="bronze_ingestion_checkpoint")
    except Exception as exc:
        raise AirflowException(
            f"Erro ao executar checkpoint Great Expectations: {exc}"
        ) from exc

    if not result.success:
        raise AirflowException(
            f"Great Expectations validation failed: {result}"
        )

    log.info("Validação Bronze aprovada pelo Great Expectations.")


def log_ingestion_summary(**context) -> None:
    """Lê metadados das Delta tables no MinIO e registra resumo em bronze.ingestion_log.

    Utiliza templates Jinja para capturar ds, run_id e configurações do DAG run.
    Publica o resumo também via XCom para tasks downstream.
    """
    ds: str = context["ds"]
    run_id: str = context["run_id"]
    dag_run_conf: dict = context["dag_run"].conf or {}

    datasets = dag_run_conf.get(
        "datasets", ["localidades", "pib", "populacao", "alfabetizacao"]
    )

    log.info(
        "Registrando resumo de ingestão | ds=%s | run_id=%s | datasets=%s",
        ds, run_id, datasets,
    )

    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    summary_rows = []

    for dataset in datasets:
        prefix = f"{dataset}/"
        file_path = f"s3a://ibge-bronze/{prefix}"
        records_count = None

        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket="ibge-bronze", Prefix=prefix)
            parquet_files = [
                obj["Key"]
                for page in pages
                for obj in page.get("Contents", [])
                if obj["Key"].endswith(".parquet")
            ]
            records_count = len(parquet_files)
            log.info("Dataset %s: %d arquivo(s) Parquet encontrado(s).", dataset, records_count)
        except Exception as exc:
            log.warning("Não foi possível listar arquivos para %s: %s", dataset, exc)

        summary_rows.append(
            (dataset, records_count, file_path, run_id, "success", None)
        )

    try:
        conn = psycopg2.connect(**PG_CONN)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO bronze.ingestion_log
                    (dataset_name, records_count, file_path, dag_run_id, status, error_message)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                summary_rows,
            )
        conn.close()
        log.info("Resumo de ingestão registrado em bronze.ingestion_log.")
    except Exception as exc:
        raise AirflowException(
            f"Falha ao registrar resumo no PostgreSQL: {exc}"
        ) from exc

    context["ti"].xcom_push(key="ingestion_summary", value={"datasets": datasets, "run_id": run_id, "ds": ds})


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ibge_bronze_ingestion_dag",
    description="Orquestra a ingestão das APIs do IBGE para a camada Bronze (Delta Lake no MinIO).",
    schedule_interval="0 3 1 * *",
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bronze", "ingestion", "spark", "delta-lake", "ibge"],
    params={
        "datasets": Param(
            default=["localidades", "pib", "populacao", "alfabetizacao"],
            type="array",
            description="Datasets IBGE a ingerir",
        ),
        "force_reload": Param(
            default=False,
            type="boolean",
            description="Força reprocessamento mesmo se dados já existirem",
        ),
    },
) as dag:

    # ------------------------------------------------------------------
    # Task 1 — Verificar conectividade MinIO
    # ------------------------------------------------------------------
    t_check_minio = PythonOperator(
        task_id="check_minio_connectivity",
        python_callable=check_minio_connectivity,
        doc_md="Verifica se o MinIO está acessível via boto3 (list_buckets).",
    )

    # ------------------------------------------------------------------
    # Task 2 — Verificar saúde da API IBGE
    # ------------------------------------------------------------------
    t_check_ibge_api = HttpSensor(
        task_id="check_ibge_api_health",
        http_conn_id="ibge_api",
        endpoint="api/v1/localidades/regioes",
        method="GET",
        response_check=lambda response: response.status_code == 200,
        timeout=300,
        poke_interval=60,
        mode="reschedule",
        doc_md=(
            "HttpSensor que aguarda a API IBGE responder com HTTP 200 antes de prosseguir. "
            "Endpoint: https://servicodados.ibge.gov.br/api/v1/localidades/regioes"
        ),
    )

    # ------------------------------------------------------------------
    # Task 3 — Criar tabela de metadados Bronze
    # ------------------------------------------------------------------
    t_create_metadata = PythonOperator(
        task_id="create_bronze_metadata_table",
        python_callable=create_bronze_metadata_table,
        doc_md="Cria bronze.ingestion_log no PostgreSQL ibge_dw caso não exista.",
    )

    # ------------------------------------------------------------------
    # Task 4 — Ingestão: localidades
    # ------------------------------------------------------------------
    t_ingest_localidades = SparkSubmitOperator(
        task_id="ingest_localidades",
        application="/opt/airflow/spark/jobs/ibge_ingestion.py",
        conn_id="spark_default",
        application_args=["--datasets", "localidades", "--dag-run-id", "{{ run_id }}"],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="2g",
        total_executor_cores=2,
        name="ibge_ingest_localidades_{{ run_id }}",
        doc_md="Ingestão do dataset 'localidades' via SparkSubmitOperator → Delta Lake no MinIO.",
    )

    # ------------------------------------------------------------------
    # Task 5 — Ingestão: pib
    # ------------------------------------------------------------------
    t_ingest_pib = SparkSubmitOperator(
        task_id="ingest_pib",
        application="/opt/airflow/spark/jobs/ibge_ingestion.py",
        conn_id="spark_default",
        application_args=["--datasets", "pib", "--dag-run-id", "{{ run_id }}"],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="2g",
        total_executor_cores=2,
        name="ibge_ingest_pib_{{ run_id }}",
        doc_md="Ingestão do dataset 'pib' via SparkSubmitOperator → Delta Lake no MinIO.",
    )

    # ------------------------------------------------------------------
    # Task 6 — Ingestão: populacao
    # ------------------------------------------------------------------
    t_ingest_populacao = SparkSubmitOperator(
        task_id="ingest_populacao",
        application="/opt/airflow/spark/jobs/ibge_ingestion.py",
        conn_id="spark_default",
        application_args=["--datasets", "populacao", "--dag-run-id", "{{ run_id }}"],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="2g",
        total_executor_cores=2,
        name="ibge_ingest_populacao_{{ run_id }}",
        doc_md="Ingestão do dataset 'populacao' via SparkSubmitOperator → Delta Lake no MinIO.",
    )

    # ------------------------------------------------------------------
    # Task 7 — Ingestão: alfabetizacao
    # ------------------------------------------------------------------
    t_ingest_alfabetizacao = SparkSubmitOperator(
        task_id="ingest_alfabetizacao",
        application="/opt/airflow/spark/jobs/ibge_ingestion.py",
        conn_id="spark_default",
        application_args=["--datasets", "alfabetizacao", "--dag-run-id", "{{ run_id }}"],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="2g",
        driver_memory="2g",
        total_executor_cores=2,
        name="ibge_ingest_alfabetizacao_{{ run_id }}",
        doc_md="Ingestão do dataset 'alfabetizacao' via SparkSubmitOperator → Delta Lake no MinIO.",
    )

    # ------------------------------------------------------------------
    # Task 8 — Validação Bronze com Great Expectations
    # ------------------------------------------------------------------
    t_validate_bronze_ge = PythonOperator(
        task_id="validate_bronze_ge",
        python_callable=validate_bronze_ge,
        doc_md=(
            "Executa bronze_ingestion_checkpoint no Great Expectations 0.18. "
            "Falha a task se qualquer expectativa não for satisfeita."
        ),
    )

    # ------------------------------------------------------------------
    # Task 9 — Log do resumo de ingestão
    # ------------------------------------------------------------------
    t_log_ingestion_summary = PythonOperator(
        task_id="log_ingestion_summary",
        python_callable=log_ingestion_summary,
        doc_md=(
            "Conta arquivos Parquet em cada Delta table Bronze e insere resumo "
            "em bronze.ingestion_log. Usa Jinja: {{ ds }}, {{ run_id }}, {{ dag_run.conf }}."
        ),
    )

    # ------------------------------------------------------------------
    # Task 10 — Disparar Silver DAG
    # ------------------------------------------------------------------
    t_trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_dag",
        trigger_dag_id="ibge_silver_transform_dag",
        conf={"triggered_by": "{{ run_id }}", "reference_date": "{{ ds }}"},
        wait_for_completion=False,
        doc_md="Dispara ibge_silver_transform_dag passando run_id e reference_date.",
    )

    # ------------------------------------------------------------------
    # Dependências
    # ------------------------------------------------------------------
    [t_check_minio, t_check_ibge_api] >> t_create_metadata
    t_create_metadata >> [
        t_ingest_localidades,
        t_ingest_pib,
        t_ingest_populacao,
        t_ingest_alfabetizacao,
    ]
    [
        t_ingest_localidades,
        t_ingest_pib,
        t_ingest_populacao,
        t_ingest_alfabetizacao,
    ] >> t_validate_bronze_ge
    t_validate_bronze_ge >> t_log_ingestion_summary >> t_trigger_silver
