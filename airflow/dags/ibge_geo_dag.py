"""
DAG: ibge_geo_dag
Descrição: Ingere polígonos municipais da API de Malhas IBGE, processa com PostGIS e
           popula gold.dim_municipio_geo com geometrias validadas.

Schedule: "0 4 1 * *"  — mensal, às 04:00 do dia 1 de cada mês (após bronze_ingestion_dag)
Tags: ['geo', 'postgis', 'bronze', 'silver', 'gold']

Fluxo:
    check_postgis → ingest_geo_bronze → process_silver_geo
        → validate_geo_quality → build_gold_geo_dim → log_geo_summary

Variáveis de ambiente esperadas (Airflow Variables ou env):
    POSTGRES_CONN — string de conexão psycopg2 para ibge_dw
    SPARK_MASTER_URL — URL do Spark master (ex: spark://spark-master:7077)
    DELTA_GEO_PATH — caminho Delta para bronze de geometrias (ex: s3a://ibge-bronze/geometrias/)
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configurações padrão da DAG
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=10),
    "execution_timeout": timedelta(hours=3),
}

SPARK_CONF = {
    "spark.sql.extensions":
        "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog":
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.hadoop.fs.s3a.endpoint":
        os.getenv("S3_ENDPOINT", "http://minio:9000"),
    "spark.hadoop.fs.s3a.access.key":
        os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
    "spark.hadoop.fs.s3a.secret.key":
        os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin123"),
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl":
        "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.executor.memory": "2g",
    "spark.driver.memory":   "1g",
}

POSTGRES_CONN = os.getenv(
    "POSTGRES_CONN",
    "host=postgres port=5432 dbname=ibge_dw user=dw_user password=dw_pass",
)

GEO_INGESTION_SCRIPT = "/opt/airflow/dags/../../../spark/jobs/ibge_geo_ingestion.py"

# ---------------------------------------------------------------------------
# Task 1: Verificar PostGIS
# ---------------------------------------------------------------------------

def check_postgis_available(**context) -> str:
    """
    Verifica que o PostgreSQL está disponível e que a extensão PostGIS está instalada.
    Falha com AirflowException se PostGIS não estiver presente.

    Returns:
        String com a versão do PostGIS instalada.
    """
    logger.info("Verificando disponibilidade do PostGIS em ibge_dw...")

    try:
        with psycopg2.connect(POSTGRES_CONN) as conn:
            with conn.cursor() as cur:
                # Verificar se PostGIS está instalado
                cur.execute("SELECT PostGIS_Version();")
                row = cur.fetchone()
                if not row or not row[0]:
                    raise AirflowException(
                        "PostGIS não encontrado! "
                        "Certifique-se de usar postgis/postgis:15-3.4 no docker-compose.yml "
                        "e que CREATE EXTENSION postgis foi executado em ibge_dw."
                    )
                postgis_version = row[0].strip()

                # Verificar tabelas bronze e silver
                cur.execute("""
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema IN ('bronze', 'silver', 'gold')
                      AND table_name IN (
                          'raw_municipio_geometries',
                          'municipio_geometries',
                          'dim_municipio_geo'
                      )
                """)
                table_count = cur.fetchone()[0]
                if table_count < 3:
                    raise AirflowException(
                        f"Tabelas geoespaciais não encontradas ({table_count}/3). "
                        "Execute o init_db.sql completo antes de rodar esta DAG."
                    )

                logger.info("PostGIS %s instalado. Tabelas geoespaciais: OK.", postgis_version)
                return postgis_version

    except psycopg2.OperationalError as exc:
        raise AirflowException(
            f"Não foi possível conectar ao PostgreSQL: {exc}"
        ) from exc


# ---------------------------------------------------------------------------
# Task 3: Processar silver geometrias
# ---------------------------------------------------------------------------

def process_silver_geo_task(**context) -> None:
    """
    Invoca process_silver_geometries() diretamente (sem Spark).
    Mais eficiente para operações PostGIS puras que não precisam de processamento distribuído.
    """
    # Import lazy para evitar dependência de PySpark no worker Airflow
    import sys
    spark_jobs_path = os.path.join(os.path.dirname(__file__), "..", "..", "spark", "jobs")
    if spark_jobs_path not in sys.path:
        sys.path.insert(0, os.path.abspath(spark_jobs_path))

    from ibge_geo_ingestion import process_silver_geometries  # noqa: PLC0415

    logger.info("Iniciando processamento silver de geometrias PostGIS...")
    process_silver_geometries(POSTGRES_CONN)
    logger.info("Processamento silver concluído.")


# ---------------------------------------------------------------------------
# Task 4: Validar qualidade geoespacial
# ---------------------------------------------------------------------------

def validate_geo_quality_task(**context) -> dict:
    """
    Valida qualidade das geometrias na camada silver.
    Falha (AirflowException) se mais de 5% das geometrias forem inválidas.

    Returns:
        Dict com relatório de qualidade (pushed ao XCom para uso em log_geo_summary).
    """
    import sys
    spark_jobs_path = os.path.join(os.path.dirname(__file__), "..", "..", "spark", "jobs")
    if spark_jobs_path not in sys.path:
        sys.path.insert(0, os.path.abspath(spark_jobs_path))

    from ibge_geo_ingestion import validate_geometries  # noqa: PLC0415

    logger.info("Validando qualidade das geometrias silver...")
    report = validate_geometries(POSTGRES_CONN)

    pct_invalidas = report.get("pct_invalidas", 0.0)
    LIMITE_INVALIDAS_PCT = 5.0  # tolerância: até 5% de geometrias inválidas

    logger.info("Relatório de qualidade: %s", report)

    if pct_invalidas > LIMITE_INVALIDAS_PCT:
        raise AirflowException(
            f"Qualidade geoespacial abaixo do mínimo aceitável: "
            f"{pct_invalidas:.2f}% de geometrias inválidas "
            f"(limite: {LIMITE_INVALIDAS_PCT}%). "
            f"Municípios inválidos: {report.get('invalidas_lista', [])}"
        )

    context["task_instance"].xcom_push(key="geo_quality_report", value=report)
    logger.info("Validação OK: %.2f%% de geometrias inválidas.", pct_invalidas)
    return report


# ---------------------------------------------------------------------------
# Task 5: Construir gold.dim_municipio_geo
# ---------------------------------------------------------------------------

def build_gold_geo_dim_task(**context) -> None:
    """
    Invoca build_gold_geo() para popular gold.dim_municipio_geo com join
    entre geometrias silver e indicadores socioeconômicos.
    """
    import sys
    spark_jobs_path = os.path.join(os.path.dirname(__file__), "..", "..", "spark", "jobs")
    if spark_jobs_path not in sys.path:
        sys.path.insert(0, os.path.abspath(spark_jobs_path))

    from ibge_geo_ingestion import build_gold_geo  # noqa: PLC0415

    logger.info("Construindo gold.dim_municipio_geo...")
    build_gold_geo(POSTGRES_CONN)
    logger.info("gold.dim_municipio_geo atualizado com sucesso.")


# ---------------------------------------------------------------------------
# Task 6: Log de resumo geoespacial
# ---------------------------------------------------------------------------

def log_geo_summary_task(**context) -> None:
    """
    Registra estatísticas finais do pipeline geoespacial.
    Verifica valores esperados para validar integridade dos dados:
      - Total ~5570 municípios
      - Área total Brasil ~8.510.000 km²
      - Maior município: Altamira-PA ~159.696 km²
      - Menor município: Santa Cruz de Minas-MG ~3,5 km²
    """
    logger.info("=" * 60)
    logger.info("RESUMO DO PIPELINE GEOESPACIAL IBGE")
    logger.info("=" * 60)

    try:
        with psycopg2.connect(POSTGRES_CONN) as conn:
            with conn.cursor() as cur:

                # Total de municípios com geometria
                cur.execute("SELECT COUNT(*) FROM gold.dim_municipio_geo WHERE geom IS NOT NULL")
                total_com_geom = cur.fetchone()[0]

                # Municípios com geometria inválida
                cur.execute("""
                    SELECT COUNT(*) FROM silver.municipio_geometries WHERE NOT is_valid
                """)
                total_invalidos = cur.fetchone()[0]

                # Área total do Brasil (deve ser ~8.510.000 km²)
                cur.execute("""
                    SELECT ROUND(SUM(area_km2)::numeric, 0)
                    FROM gold.dim_municipio_geo
                    WHERE area_km2 IS NOT NULL
                """)
                area_total = cur.fetchone()[0]

                # Município de maior área (Altamira-PA ~159.696 km²)
                cur.execute("""
                    SELECT municipio_nome, uf_sigla, ROUND(area_km2, 0)
                    FROM gold.dim_municipio_geo
                    WHERE area_km2 IS NOT NULL
                    ORDER BY area_km2 DESC
                    LIMIT 1
                """)
                maior = cur.fetchone()

                # Município de menor área (Santa Cruz de Minas-MG ~3,5 km²)
                cur.execute("""
                    SELECT municipio_nome, uf_sigla, ROUND(area_km2, 2)
                    FROM gold.dim_municipio_geo
                    WHERE area_km2 > 0
                    ORDER BY area_km2 ASC
                    LIMIT 1
                """)
                menor = cur.fetchone()

                # Municípios com arquipélago (múltiplos polígonos)
                cur.execute("""
                    SELECT COUNT(*) FROM gold.dim_municipio_geo WHERE is_archipelago = TRUE
                """)
                total_arquipelagos = cur.fetchone()[0]

        logger.info("Total de municípios com geometria : %d", total_com_geom)
        logger.info("Municípios com geometria inválida : %d", total_invalidos)
        logger.info("Área total do Brasil calculada    : %s km²", area_total)
        logger.info("  (Esperado: ~8.510.000 km²)")

        if maior:
            logger.info(
                "Município de maior área            : %s - %s (%s km²)",
                maior[0], maior[1], maior[2]
            )
            logger.info("  (Esperado: Altamira-PA ~159.696 km²)")

        if menor:
            logger.info(
                "Município de menor área            : %s - %s (%s km²)",
                menor[0], menor[1], menor[2]
            )
            logger.info("  (Esperado: Santa Cruz de Minas-MG ~3,5 km²)")

        logger.info("Municípios arquipélago/ilhas      : %d", total_arquipelagos)

        # Alerta se área total muito diferente do esperado
        AREA_BRASIL_ESPERADA = 8_510_000
        TOLERANCIA_PCT = 5.0
        if area_total:
            desvio_pct = abs(float(area_total) - AREA_BRASIL_ESPERADA) / AREA_BRASIL_ESPERADA * 100
            if desvio_pct > TOLERANCIA_PCT:
                logger.warning(
                    "ATENÇÃO: Área total calculada (%s km²) diverge %.1f%% do esperado "
                    "(%d km²). Verifique se todos os municípios foram ingeridos.",
                    area_total, desvio_pct, AREA_BRASIL_ESPERADA
                )
            else:
                logger.info(
                    "Área total dentro da tolerância (desvio: %.2f%%).", desvio_pct
                )

    except psycopg2.Error as exc:
        logger.error("Erro ao gerar resumo geoespacial: %s", exc)

    logger.info("=" * 60)


# ---------------------------------------------------------------------------
# Definição da DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ibge_geo_dag",
    description=(
        "Ingere polígonos municipais da API de Malhas IBGE, processa com PostGIS "
        "e popula gold.dim_municipio_geo com geometrias validadas."
    ),
    schedule="0 4 1 * *",  # 1º dia de cada mês às 04:00
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["geo", "postgis", "bronze", "silver", "gold"],
    doc_md="""
## ibge_geo_dag

Pipeline de ingestão geoespacial dos polígonos municipais do IBGE.

### Fluxo
1. **check_postgis** — Verifica que PostGIS está instalado e tabelas criadas
2. **ingest_geo_bronze** — Spark: busca geometrias da API de Malhas (27 UFs), salva Delta + PostgreSQL bronze
3. **process_silver_geo** — Python: processa geometrias com ST_GeomFromGeoJSON, calcula área, perímetro, centróide
4. **validate_geo_quality** — Falha se >5% de geometrias inválidas
5. **build_gold_geo_dim** — Python: JOIN silver + indicadores socioeconômicos → gold.dim_municipio_geo
6. **log_geo_summary** — Loga estatísticas finais (área total, maior/menor município, etc.)

### APIs utilizadas
- Malhas por estado: `https://servicodados.ibge.gov.br/api/v3/malhas/estados/{uf_id}/municipios?formato=application/vnd.geo+json`

### Requisitos
- `postgis/postgis:15-3.4` no docker-compose.yml
- Extensões PostGIS ativas em ibge_dw (via init_db.sql)
- `ibge_bronze_ingestion_dag` concluído (gold.fct_indicadores populado)
    """,
) as dag:

    # ── Task 1: Verificar PostGIS ──────────────────────────────────────────
    check_postgis = PythonOperator(
        task_id="check_postgis_available",
        python_callable=check_postgis_available,
        doc_md="Verifica PostGIS_Version() no PostgreSQL. Falha se não instalado.",
    )

    # ── Task 2: Ingestão bronze (Spark) ────────────────────────────────────
    ingest_geo_bronze = SparkSubmitOperator(
        task_id="ingest_geo_bronze",
        application=GEO_INGESTION_SCRIPT,
        conn_id="spark_default",
        conf=SPARK_CONF,
        packages="io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4",
        verbose=False,
        execution_timeout=timedelta(hours=2),
        doc_md=(
            "Busca geometrias de todos os 5570 municípios em 27 requests "
            "(um por UF). Salva no Delta bronze e PostgreSQL bronze."
        ),
    )

    # ── Task 3: Processar silver (PostGIS puro) ────────────────────────────
    process_silver_geo = PythonOperator(
        task_id="process_silver_geo",
        python_callable=process_silver_geo_task,
        execution_timeout=timedelta(hours=1),
        doc_md=(
            "Executa ST_GeomFromGeoJSON, ST_Area (::geography), ST_Centroid "
            "e ST_IsValid para todas as geometrias bronze."
        ),
    )

    # ── Task 4: Validar qualidade geoespacial ──────────────────────────────
    validate_geo_quality = PythonOperator(
        task_id="validate_geo_quality",
        python_callable=validate_geo_quality_task,
        doc_md="Falha se mais de 5% das geometrias forem ST_IsValid = false.",
    )

    # ── Task 5: Construir gold.dim_municipio_geo ───────────────────────────
    build_gold_geo_dim = PythonOperator(
        task_id="build_gold_geo_dim",
        python_callable=build_gold_geo_dim_task,
        execution_timeout=timedelta(minutes=30),
        doc_md=(
            "JOIN silver.municipio_geometries + gold.fct_indicadores → "
            "gold.dim_municipio_geo com GeoJSON serializado (ST_AsGeoJSON 6 decimais)."
        ),
    )

    # ── Task 6: Log de resumo ──────────────────────────────────────────────
    log_geo_summary = PythonOperator(
        task_id="log_geo_summary",
        python_callable=log_geo_summary_task,
        doc_md=(
            "Loga: total municípios com geometria, total inválidas, área total Brasil "
            "(esperado ~8.510.000 km²), maior e menor município."
        ),
    )

    # ── Fluxo ──────────────────────────────────────────────────────────────
    (
        check_postgis
        >> ingest_geo_bronze
        >> process_silver_geo
        >> validate_geo_quality
        >> build_gold_geo_dim
        >> log_geo_summary
    )
