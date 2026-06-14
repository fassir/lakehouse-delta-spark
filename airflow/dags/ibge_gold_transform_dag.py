"""
DAG: ibge_gold_transform_dag
Descrição: Orquestra as transformações da camada Gold do lakehouse IBGE.
           Produz dimensões, fatos e data marts otimizados para analytics,
           sincroniza resultados no PostgreSQL ibge_dw para consumo pelo Grafana,
           e executa OPTIMIZE + VACUUM nas Delta tables Gold.
Schedule: None (triggered pelo ibge_silver_transform_dag)
Tags: ['gold', 'analytics', 'spark', 'delta-lake']

Pipeline:
    run_gold_dim_municipio ─┐
    run_gold_fct_indicadores ┼──► sync_gold_to_postgres ──► optimize_delta_tables ──► notify_pipeline_complete
    run_gold_mart_ranking ──┘
"""

from __future__ import annotations

import logging
import time
from datetime import timedelta

import boto3
import pandas as pd
import psycopg2
import s3fs
from pyspark.sql import SparkSession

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
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=4),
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

# Mapeamento tabela → path S3 do Parquet Gold
GOLD_TABLES = {
    "dim_municipio": "s3://ibge-gold/dim_municipio/",
    "fct_indicadores": "s3://ibge-gold/fct_indicadores/",
    "mart_ranking_uf": "s3://ibge-gold/mart_ranking_uf/",
}

# Paths Delta para OPTIMIZE / VACUUM
GOLD_DELTA_PATHS = {
    "dim_municipio": "s3a://ibge-gold/dim_municipio/",
    "fct_indicadores": "s3a://ibge-gold/fct_indicadores/",
    "mart_ranking_uf": "s3a://ibge-gold/mart_ranking_uf/",
}

# ---------------------------------------------------------------------------
# Python callables
# ---------------------------------------------------------------------------


def sync_gold_to_postgres(**context) -> None:
    """Lê os Parquet das tabelas Gold no MinIO e carrega no PostgreSQL ibge_dw schema gold.

    Utiliza pandas.read_parquet via s3fs para ler os dados e DataFrame.to_sql
    para persistir no PostgreSQL. Cria o schema gold se não existir.

    Raises:
        AirflowException: Se a leitura do S3 ou a carga no PostgreSQL falharem.
    """
    log.info("Iniciando sincronização Gold MinIO → PostgreSQL ibge_dw.gold.*")

    s3_filesystem = s3fs.S3FileSystem(
        anon=False,
        key=MINIO_ACCESS_KEY,
        secret=MINIO_SECRET_KEY,
        client_kwargs={"endpoint_url": MINIO_ENDPOINT},
    )

    # Garantir que o schema gold existe
    try:
        conn = psycopg2.connect(**PG_CONN)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        conn.close()
        log.info("Schema gold verificado/criado no PostgreSQL.")
    except Exception as exc:
        raise AirflowException(f"Falha ao criar schema gold no PostgreSQL: {exc}") from exc

    # Montar connection string para SQLAlchemy (usado por pandas.to_sql)
    pg_url = (
        f"postgresql+psycopg2://{PG_CONN['user']}:{PG_CONN['password']}"
        f"@{PG_CONN['host']}:{PG_CONN['port']}/{PG_CONN['dbname']}"
    )

    import sqlalchemy

    engine = sqlalchemy.create_engine(pg_url)

    record_counts: dict[str, int] = {}

    for table_name, s3_path in GOLD_TABLES.items():
        log.info("Carregando %s de %s para gold.%s", table_name, s3_path, table_name)
        try:
            df = pd.read_parquet(s3_path, filesystem=s3_filesystem)
            row_count = len(df)
            df.to_sql(
                name=table_name,
                con=engine,
                schema="gold",
                if_exists="replace",
                index=False,
                chunksize=10_000,
                method="multi",
            )
            record_counts[table_name] = row_count
            log.info("Tabela gold.%s carregada: %d registros.", table_name, row_count)
        except Exception as exc:
            raise AirflowException(
                f"Falha ao sincronizar tabela {table_name}: {exc}"
            ) from exc

    engine.dispose()
    context["ti"].xcom_push(key="gold_record_counts", value=record_counts)
    log.info("Sincronização Gold completa: %s", record_counts)


def optimize_delta_tables(**context) -> None:
    """Executa OPTIMIZE + VACUUM nas tabelas Delta Gold usando SparkSession local.

    OPTIMIZE aplica compactação de small files com Z-ORDER por municipio_codigo.
    VACUUM remove arquivos de versões antigas com retenção de 168 horas (7 dias).

    Raises:
        AirflowException: Se o SparkSession falhar ou os comandos SQL retornarem erro.
    """
    log.info("Iniciando OPTIMIZE + VACUUM nas Delta tables Gold.")

    spark = (
        SparkSession.builder
        .appName("ibge_gold_optimize")
        .config("spark.master", "spark://spark-master:7077")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.1.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        )
        .getOrCreate()
    )

    try:
        for table_name, path in GOLD_DELTA_PATHS.items():
            log.info("OPTIMIZE %s (path=%s)", table_name, path)
            spark.sql(
                f"OPTIMIZE delta.`{path}` ZORDER BY (municipio_codigo)"
            )
            log.info("VACUUM %s — retain 168h", table_name)
            spark.sql(
                f"VACUUM delta.`{path}` RETAIN 168 HOURS"
            )
            log.info("OPTIMIZE + VACUUM concluídos para %s.", table_name)
    except Exception as exc:
        raise AirflowException(
            f"Falha durante OPTIMIZE/VACUUM nas tabelas Gold: {exc}"
        ) from exc
    finally:
        spark.stop()

    log.info("Manutenção Delta Gold concluída.")


def notify_pipeline_complete(**context) -> None:
    """Calcula métricas finais do pipeline e loga o resumo completo Bronze → Gold.

    Coleta:
        - Contagem de registros em cada tabela Gold (via XCom do sync_gold_to_postgres)
        - Tempo total do pipeline usando dag_run.start_date via Jinja

    Raises:
        AirflowException: Se não conseguir recuperar os XComs necessários.
    """
    dag_run = context["dag_run"]
    start_date = dag_run.start_date
    end_time = time.time()
    pipeline_duration_s = (
        end_time - start_date.timestamp() if start_date else None
    )

    gold_record_counts: dict = context["ti"].xcom_pull(
        task_ids="sync_gold_to_postgres", key="gold_record_counts"
    ) or {}

    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    layer_file_counts: dict[str, int] = {}
    for layer in ["bronze", "silver", "gold"]:
        try:
            paginator = s3_client.get_paginator("list_objects_v2")
            pages = paginator.paginate(
                Bucket=f"ibge-{layer}", Prefix="", Delimiter=""
            )
            count = sum(
                1
                for page in pages
                for obj in page.get("Contents", [])
                if obj["Key"].endswith(".parquet")
            )
            layer_file_counts[layer] = count
        except Exception as exc:
            log.warning("Não foi possível contar arquivos da camada %s: %s", layer, exc)
            layer_file_counts[layer] = -1

    summary_lines = [
        "=" * 60,
        "PIPELINE IBGE LAKEHOUSE — RESUMO FINAL",
        "=" * 60,
        f"  DAG Run ID     : {context['run_id']}",
        f"  Data referência: {context['ds']}",
        f"  Início (UTC)   : {dag_run.start_date}",
        f"  Duração total  : {pipeline_duration_s:.1f}s"
        if pipeline_duration_s else "  Duração total  : N/A",
        "",
        "  Registros Gold por tabela:",
    ]
    for tbl, cnt in gold_record_counts.items():
        summary_lines.append(f"    - {tbl}: {cnt:,} registros")

    summary_lines += [
        "",
        "  Arquivos Parquet por camada:",
    ]
    for layer, cnt in layer_file_counts.items():
        summary_lines.append(f"    - {layer}: {cnt} arquivo(s)")

    summary_lines.append("=" * 60)

    log.info("\n".join(summary_lines))
    context["ti"].xcom_push(
        key="pipeline_summary",
        value={
            "gold_record_counts": gold_record_counts,
            "layer_file_counts": layer_file_counts,
            "pipeline_duration_s": pipeline_duration_s,
            "run_id": context["run_id"],
            "ds": context["ds"],
        },
    )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ibge_gold_transform_dag",
    description=(
        "Transforma dados Silver IBGE para a camada Gold: dimensões, fatos e "
        "data marts. Sincroniza no PostgreSQL e otimiza Delta tables."
    ),
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["gold", "analytics", "spark", "delta-lake"],
) as dag:

    # ------------------------------------------------------------------
    # Task 1 — Gold: dim_municipio
    # ------------------------------------------------------------------
    t_gold_dim_municipio = SparkSubmitOperator(
        task_id="run_gold_dim_municipio",
        application="/opt/airflow/spark/jobs/ibge_gold_transform.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "dim_municipio",
            "--dag-run-id", "{{ run_id }}",
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="ibge_gold_dim_municipio_{{ run_id }}",
        doc_md="Produz a dimensão dim_municipio na camada Gold.",
    )

    # ------------------------------------------------------------------
    # Task 2 — Gold: fct_indicadores
    # ------------------------------------------------------------------
    t_gold_fct_indicadores = SparkSubmitOperator(
        task_id="run_gold_fct_indicadores",
        application="/opt/airflow/spark/jobs/ibge_gold_transform.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "fct_indicadores",
            "--dag-run-id", "{{ run_id }}",
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="ibge_gold_fct_indicadores_{{ run_id }}",
        doc_md="Produz a tabela fato fct_indicadores na camada Gold.",
    )

    # ------------------------------------------------------------------
    # Task 3 — Gold: mart_ranking
    # ------------------------------------------------------------------
    t_gold_mart_ranking = SparkSubmitOperator(
        task_id="run_gold_mart_ranking",
        application="/opt/airflow/spark/jobs/ibge_gold_transform.py",
        conn_id="spark_default",
        application_args=[
            "--layer", "mart_ranking",
            "--dag-run-id", "{{ run_id }}",
        ],
        conf=SPARK_DELTA_CONF,
        packages=SPARK_PACKAGES,
        executor_memory="4g",
        driver_memory="2g",
        total_executor_cores=4,
        name="ibge_gold_mart_ranking_{{ run_id }}",
        doc_md="Produz o data mart mart_ranking na camada Gold.",
    )

    # ------------------------------------------------------------------
    # Task 4 — Sincronizar Gold → PostgreSQL (para Grafana)
    # ------------------------------------------------------------------
    t_sync_gold_to_postgres = PythonOperator(
        task_id="sync_gold_to_postgres",
        python_callable=sync_gold_to_postgres,
        doc_md=(
            "Lê Parquet das tabelas Gold via s3fs/pandas e carrega "
            "em ibge_dw.gold.* (dim_municipio, fct_indicadores, mart_ranking_uf) "
            "para consumo pelo Grafana."
        ),
    )

    # ------------------------------------------------------------------
    # Task 5 — OPTIMIZE + VACUUM nas Delta tables Gold
    # ------------------------------------------------------------------
    t_optimize_delta = PythonOperator(
        task_id="optimize_delta_tables",
        python_callable=optimize_delta_tables,
        doc_md=(
            "Executa OPTIMIZE (Z-ORDER por municipio_codigo) e VACUUM "
            "(retain 168h) em todas as Delta tables Gold via SparkSession local."
        ),
    )

    # ------------------------------------------------------------------
    # Task 6 — Notificação de pipeline completo
    # ------------------------------------------------------------------
    t_notify_complete = PythonOperator(
        task_id="notify_pipeline_complete",
        python_callable=notify_pipeline_complete,
        doc_md=(
            "Calcula e loga métricas finais do pipeline (Bronze → Gold): "
            "registros por tabela, arquivos por camada, duração total. "
            "Usa Jinja: {{ dag_run.start_date }}."
        ),
    )

    # ------------------------------------------------------------------
    # Dependências
    # ------------------------------------------------------------------
    [t_gold_dim_municipio, t_gold_fct_indicadores, t_gold_mart_ranking] >> t_sync_gold_to_postgres
    t_sync_gold_to_postgres >> t_optimize_delta >> t_notify_complete
