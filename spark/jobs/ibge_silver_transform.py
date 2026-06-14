"""
Job PySpark: ibge_silver_transform.py
Descrição: Lê dados da camada bronze (Delta Lake), limpa, enriquece e salva na camada silver.
Camada: Silver
Formato: Delta Lake

Uso:
    spark-submit ibge_silver_transform.py [--env prod]

Dependências:
    - delta-spark 3.1.0
    - hadoop-aws 3.3.4
    - aws-java-sdk-bundle 1.12.262
"""

import argparse
import json
import logging
import sys
import time
from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from utils.spark_utils import get_spark_session, read_delta, write_delta

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------
BRONZE_BASE = "s3a://ibge-bronze"
SILVER_BASE = "s3a://ibge-silver"

BRONZE_LOCALIDADES = f"{BRONZE_BASE}/localidades/"
BRONZE_PIB = f"{BRONZE_BASE}/pib/"
BRONZE_POPULACAO = f"{BRONZE_BASE}/populacao/"
BRONZE_ALFABETIZACAO = f"{BRONZE_BASE}/alfabetizacao/"

SILVER_MUNICIPIOS = f"{SILVER_BASE}/municipios/"
SILVER_QUALITY = f"{SILVER_BASE}/_quality/reports/"


# ---------------------------------------------------------------------------
# Categorização helpers (expressões de coluna)
# ---------------------------------------------------------------------------

def _porte_municipio_expr() -> F.Column:
    """
    Categoriza o porte do município com base na população.

    Categorias:
        - Metrópole    : > 1.000.000
        - Grande       : 500.000 – 1.000.000
        - Médio        : 100.000 – 500.000
        - Pequeno      : 20.000 – 100.000
        - Muito Pequeno: < 20.000
    """
    return (
        F.when(F.col("populacao") > 1_000_000, "Metrópole")
        .when((F.col("populacao") > 500_000) & (F.col("populacao") <= 1_000_000), "Grande")
        .when((F.col("populacao") > 100_000) & (F.col("populacao") <= 500_000), "Médio")
        .when((F.col("populacao") > 20_000) & (F.col("populacao") <= 100_000), "Pequeno")
        .otherwise("Muito Pequeno")
    )


def _nivel_desenvolvimento_expr() -> F.Column:
    """
    Categoriza o nível de desenvolvimento com base no PIB per capita (R$).

    Categorias:
        - Alto       : > 50.000
        - Médio-Alto : 30.000 – 50.000
        - Médio      : 15.000 – 30.000
        - Baixo      : < 15.000
    """
    return (
        F.when(F.col("pib_per_capita") > 50_000, "Alto")
        .when((F.col("pib_per_capita") > 30_000) & (F.col("pib_per_capita") <= 50_000), "Médio-Alto")
        .when((F.col("pib_per_capita") > 15_000) & (F.col("pib_per_capita") <= 30_000), "Médio")
        .otherwise("Baixo")
    )


def _nivel_alfabetizacao_expr() -> F.Column:
    """
    Categoriza o nível de alfabetização com base na taxa (%).

    Categorias:
        - Excelente: > 95%
        - Bom      : 85% – 95%
        - Regular  : 70% – 85%
        - Baixo    : < 70%
    """
    return (
        F.when(F.col("taxa_alfabetizacao") > 95, "Excelente")
        .when((F.col("taxa_alfabetizacao") > 85) & (F.col("taxa_alfabetizacao") <= 95), "Bom")
        .when((F.col("taxa_alfabetizacao") > 70) & (F.col("taxa_alfabetizacao") <= 85), "Regular")
        .otherwise("Baixo")
    )


# ---------------------------------------------------------------------------
# Build Silver: Municípios
# ---------------------------------------------------------------------------

def build_municipios_silver(spark: SparkSession) -> DataFrame:
    """
    Constrói o DataFrame Silver de municípios a partir das camadas bronze.

    Operações realizadas:
    - Lê as 4 tabelas bronze (localidades, pib, populacao, alfabetizacao).
    - Realiza JOINs por código de município (6 dígitos).
    - Deriva colunas: uf_codigo, porte_municipio, nivel_desenvolvimento,
      nivel_alfabetizacao, densidade_economica.
    - Salva na camada silver particionado por regiao_sigla e uf_sigla.

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame Silver de municípios enriquecido.
    """
    logger.info("Construindo Silver: municipios...")

    # -----------------------------------------------------------------------
    # 1. Bronze: Localidades (base do JOIN)
    # -----------------------------------------------------------------------
    df_localidades = read_delta(spark, BRONZE_LOCALIDADES).select(
        F.col("municipio_id").alias("municipio_codigo"),
        F.col("municipio_nome"),
        F.col("microrregiao_id"),
        F.col("microrregiao_nome"),
        F.col("mesorregiao_id"),
        F.col("mesorregiao_nome"),
        F.col("uf_id"),
        F.col("uf_sigla"),
        F.col("uf_nome"),
        F.col("regiao_id"),
        F.col("regiao_sigla"),
        F.col("regiao_nome"),
    )

    # -----------------------------------------------------------------------
    # 2. Bronze: PIB  — código de 7 dígitos no SIDRA → truncar para 6
    # -----------------------------------------------------------------------
    df_pib = read_delta(spark, BRONZE_PIB).select(
        # O código IBGE do município tem 7 dígitos no SIDRA, 6 dígitos nas localidades.
        # Os 7 dígitos incluem o dígito verificador — removemos o último.
        F.when(
            F.length(F.col("municipio_codigo")) == 7,
            F.col("municipio_codigo").substr(1, 6),
        ).otherwise(F.col("municipio_codigo")).alias("municipio_codigo"),
        F.col("pib_total"),
        F.col("pib_per_capita"),
        F.col("ano_referencia").alias("ano_pib"),
    )

    # -----------------------------------------------------------------------
    # 3. Bronze: População
    # -----------------------------------------------------------------------
    df_pop = read_delta(spark, BRONZE_POPULACAO).select(
        F.when(
            F.length(F.col("municipio_codigo")) == 7,
            F.col("municipio_codigo").substr(1, 6),
        ).otherwise(F.col("municipio_codigo")).alias("municipio_codigo"),
        F.col("populacao"),
        F.col("ano_censo"),
    )

    # -----------------------------------------------------------------------
    # 4. Bronze: Alfabetização
    # -----------------------------------------------------------------------
    df_alfa = read_delta(spark, BRONZE_ALFABETIZACAO).select(
        F.when(
            F.length(F.col("municipio_id")) == 7,
            F.col("municipio_id").substr(1, 6),
        ).otherwise(F.col("municipio_id")).alias("municipio_codigo"),
        F.col("taxa_alfabetizacao"),
        F.col("ano_referencia").alias("ano_alfabetizacao"),
    )

    # -----------------------------------------------------------------------
    # 5. JOINs
    # -----------------------------------------------------------------------
    df_silver = (
        df_localidades
        .join(df_pib, on="municipio_codigo", how="left")
        .join(df_pop, on="municipio_codigo", how="left")
        .join(df_alfa, on="municipio_codigo", how="left")
    )

    # -----------------------------------------------------------------------
    # 6. Derivações e categorizações
    # -----------------------------------------------------------------------
    df_silver = (
        df_silver
        # uf_codigo: 2 primeiros dígitos do codigo do município
        .withColumn("uf_codigo", F.col("municipio_codigo").substr(1, 2))
        # Categorias
        .withColumn("porte_municipio", _porte_municipio_expr())
        .withColumn("nivel_desenvolvimento", _nivel_desenvolvimento_expr())
        .withColumn("nivel_alfabetizacao", _nivel_alfabetizacao_expr())
        # densidade_economica: pib_total / area_km2 — área não disponível nas APIs IBGE básicas
        .withColumn("densidade_economica", F.lit(None).cast("decimal(20,4)"))
        # Metadados silver
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    # -----------------------------------------------------------------------
    # 7. Selecionar e ordenar colunas finais
    # -----------------------------------------------------------------------
    df_silver = df_silver.select(
        "municipio_codigo",
        "municipio_nome",
        "microrregiao_id",
        "microrregiao_nome",
        "mesorregiao_id",
        "mesorregiao_nome",
        "uf_id",
        "uf_codigo",
        "uf_sigla",
        "uf_nome",
        "regiao_id",
        "regiao_sigla",
        "regiao_nome",
        "populacao",
        "ano_censo",
        "pib_total",
        "pib_per_capita",
        "ano_pib",
        "taxa_alfabetizacao",
        "ano_alfabetizacao",
        "porte_municipio",
        "nivel_desenvolvimento",
        "nivel_alfabetizacao",
        "densidade_economica",
        "silver_processed_at",
    )

    write_delta(
        df_silver,
        SILVER_MUNICIPIOS,
        mode="overwrite",
        partition_cols=["regiao_sigla", "uf_sigla"],
        zorder_cols=["municipio_codigo"],
    )

    count = df_silver.count()
    logger.info("Silver municipios salvo em '%s'. Registros: %d", SILVER_MUNICIPIOS, count)
    return df_silver


# ---------------------------------------------------------------------------
# Validação de qualidade Silver
# ---------------------------------------------------------------------------

def validate_silver_quality(spark: SparkSession, df: DataFrame) -> Dict:  # noqa: ARG001
    """
    Valida a qualidade do DataFrame Silver de municípios.

    Verificações:
    - Contagem de nulos por coluna crítica.
    - Duplicatas por municipio_codigo.
    - Ranges: populacao > 0, pib_per_capita > 0, taxa_alfabetizacao em [0, 100].
    - Score de qualidade geral (0–100).

    Parâmetros
    ----------
    spark : SparkSession (reservado para futuras extensões)
    df : DataFrame
        DataFrame Silver a validar.

    Retorno
    -------
    dict com:
        total_records, null_counts, duplicate_count, out_of_range_counts, quality_score.
    """
    logger.info("Executando validação de qualidade Silver...")

    total = df.count()

    # -----------------------------------------------------------------------
    # 1. Nulos em colunas críticas
    # -----------------------------------------------------------------------
    critical_cols = [
        "municipio_codigo", "municipio_nome", "uf_sigla", "regiao_sigla",
        "populacao", "pib_per_capita", "taxa_alfabetizacao",
    ]
    null_counts: Dict[str, int] = {}
    for col in critical_cols:
        if col in df.columns:
            null_counts[col] = df.filter(F.col(col).isNull()).count()

    # -----------------------------------------------------------------------
    # 2. Duplicatas
    # -----------------------------------------------------------------------
    duplicate_count = (
        df.groupBy("municipio_codigo")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    # -----------------------------------------------------------------------
    # 3. Out-of-range
    # -----------------------------------------------------------------------
    out_of_range: Dict[str, int] = {}

    if "populacao" in df.columns:
        out_of_range["populacao_lte_zero"] = df.filter(
            F.col("populacao").isNotNull() & (F.col("populacao") <= 0)
        ).count()

    if "pib_per_capita" in df.columns:
        out_of_range["pib_per_capita_lte_zero"] = df.filter(
            F.col("pib_per_capita").isNotNull() & (F.col("pib_per_capita") <= 0)
        ).count()

    if "taxa_alfabetizacao" in df.columns:
        out_of_range["taxa_alfabetizacao_out_of_0_100"] = df.filter(
            F.col("taxa_alfabetizacao").isNotNull()
            & ((F.col("taxa_alfabetizacao") < 0) | (F.col("taxa_alfabetizacao") > 100))
        ).count()

    # -----------------------------------------------------------------------
    # 4. Score de qualidade (simplificado)
    # -----------------------------------------------------------------------
    penalidades = 0
    # Penalidade por nulos em colunas críticas
    for col, cnt in null_counts.items():
        null_pct = (cnt / total * 100) if total > 0 else 0
        penalidades += min(null_pct, 20)  # máx 20 pontos por coluna

    # Penalidade por duplicatas
    dup_pct = (duplicate_count / total * 100) if total > 0 else 0
    penalidades += min(dup_pct * 2, 20)

    # Penalidade por out-of-range
    for _, cnt in out_of_range.items():
        oor_pct = (cnt / total * 100) if total > 0 else 0
        penalidades += min(oor_pct, 10)

    quality_score = max(0.0, 100.0 - penalidades)

    report = {
        "total_records": total,
        "null_counts": null_counts,
        "duplicate_count": duplicate_count,
        "out_of_range_counts": out_of_range,
        "quality_score": round(quality_score, 2),
    }

    logger.info(
        "Qualidade Silver: total=%d duplicates=%d score=%.2f",
        total, duplicate_count, quality_score,
    )
    return report


# ---------------------------------------------------------------------------
# Relatório de qualidade → Delta
# ---------------------------------------------------------------------------

def write_quality_report(
    spark: SparkSession,
    quality_dict: Dict,
    output_path: str = SILVER_QUALITY,
) -> None:
    """
    Persiste o relatório de qualidade como Delta table em formato JSON serializado.

    Parâmetros
    ----------
    spark : SparkSession
    quality_dict : dict
        Resultado de validate_silver_quality().
    output_path : str
        Caminho Delta de destino (default: s3a://ibge-silver/_quality/reports/).
    """
    schema = StructType([
        StructField("report_json", StringType(), True),
        StructField("reported_at", StringType(), True),
    ])

    record = [(json.dumps(quality_dict, ensure_ascii=False, default=str), None)]
    df = (
        spark.createDataFrame(record, schema=schema)
        .withColumn("reported_at", F.current_timestamp().cast(StringType()))
    )

    write_delta(df, output_path, mode="append")
    logger.info("Relatório de qualidade salvo em '%s'", output_path)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    """
    Ponto de entrada principal do job Silver.

    Retorno
    -------
    int
        0 em caso de sucesso, 1 em caso de falha.
    """
    parser = argparse.ArgumentParser(description="IBGE Silver Transform Job")
    parser.add_argument("--env", type=str, default="prod", choices=["dev", "staging", "prod"])
    args = parser.parse_args()

    logger.info("Iniciando IBGE Silver Transform | env=%s", args.env)
    start = time.time()

    spark = get_spark_session(
        app_name="IBGE-Silver-Transform",
        extra_configs={"spark.app.env": args.env},
    )

    try:
        df_silver = build_municipios_silver(spark)
        quality = validate_silver_quality(spark, df_silver)
        write_quality_report(spark, quality)

        logger.info(
            "Silver Transform concluído em %.2fs | score=%.2f",
            time.time() - start,
            quality["quality_score"],
        )
        return 0
    except Exception as exc:
        logger.error("Falha no Silver Transform: %s", exc, exc_info=True)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
