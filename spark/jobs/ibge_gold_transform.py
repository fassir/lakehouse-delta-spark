"""
Job PySpark: ibge_gold_transform.py
Descrição: Lê dados da camada silver, constrói dimensões, fatos e marts analíticos
           na camada gold (Delta Lake + PostgreSQL para Grafana).
Camada: Gold
Formato: Delta Lake / PostgreSQL

Uso:
    spark-submit ibge_gold_transform.py [--env prod] [--skip-postgres]

Dependências:
    - delta-spark 3.1.0
    - hadoop-aws 3.3.4
    - aws-java-sdk-bundle 1.12.262
    - postgresql JDBC driver (para escrita no DW)
"""

import argparse
import logging
import os
import sys
import time
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import StringType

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
SILVER_MUNICIPIOS = "s3a://ibge-silver/municipios/"
GOLD_BASE = "s3a://ibge-gold"
GOLD_DIM_MUNICIPIO = f"{GOLD_BASE}/dim_municipio/"
GOLD_FCT_INDICADORES = f"{GOLD_BASE}/fct_indicadores/"
GOLD_MART_RANKING = f"{GOLD_BASE}/mart_ranking/"

# PostgreSQL (Grafana)
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "ibge_dw")
PG_USER = os.getenv("POSTGRES_USER", "ibge")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "ibge123")
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"


# ---------------------------------------------------------------------------
# Dim: Município
# ---------------------------------------------------------------------------

def build_dim_municipio(spark: SparkSession) -> DataFrame:
    """
    Constrói a dimensão de municípios (DW Kimball) a partir da camada silver.

    Gera surrogate key via SHA-256 de municipio_codigo para garantir
    estabilidade e unicidade da chave dimensional.

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema da dimensão dim_municipio.
    """
    logger.info("Construindo Gold: dim_municipio...")

    df_silver = read_delta(spark, SILVER_MUNICIPIOS)

    df_dim = (
        df_silver
        # Surrogate key: SHA-256 hexadecimal do código do município
        .withColumn(
            "municipio_key",
            F.sha2(F.col("municipio_codigo").cast(StringType()), 256),
        )
        # SCD Type 1 — snapshot atual
        .withColumn("valid_from", F.current_timestamp())
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .select(
            # Surrogate & natural keys
            "municipio_key",
            "municipio_codigo",
            # Atributos descritivos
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
            # Atributos categorizados
            "porte_municipio",
            "nivel_desenvolvimento",
            "nivel_alfabetizacao",
            # SCD
            "valid_from",
            "valid_to",
            "is_current",
        )
    )

    write_delta(
        df_dim,
        GOLD_DIM_MUNICIPIO,
        mode="overwrite",
        zorder_cols=["municipio_codigo", "uf_sigla"],
    )
    count = df_dim.count()
    logger.info("dim_municipio salva em '%s'. Registros: %d", GOLD_DIM_MUNICIPIO, count)
    return df_dim


# ---------------------------------------------------------------------------
# Fct: Indicadores
# ---------------------------------------------------------------------------

def build_fct_indicadores(spark: SparkSession) -> DataFrame:
    """
    Constrói a tabela fato de indicadores econômicos e sociais por município.

    Inclui rankings:
    - pib_rank_nacional: ranking nacional por PIB per capita (decrescente).
    - pib_rank_regional: ranking por região por PIB per capita (decrescente).
    - pop_rank_nacional: ranking nacional por população (decrescente).

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema da fato fct_indicadores.
    """
    logger.info("Construindo Gold: fct_indicadores...")

    df_silver = read_delta(spark, SILVER_MUNICIPIOS)
    df_dim = read_delta(spark, GOLD_DIM_MUNICIPIO).select("municipio_key", "municipio_codigo")

    # Window specs
    w_nacional = Window.orderBy(F.desc("pib_per_capita"))
    w_regional = Window.partitionBy("regiao_sigla").orderBy(F.desc("pib_per_capita"))
    w_pop_nacional = Window.orderBy(F.desc("populacao"))

    df_fct = (
        df_silver
        .join(df_dim, on="municipio_codigo", how="left")
        .withColumn("pib_rank_nacional", F.rank().over(w_nacional))
        .withColumn("pib_rank_regional", F.rank().over(w_regional))
        .withColumn("pop_rank_nacional", F.rank().over(w_pop_nacional))
        # Indicadores calculados
        .withColumn(
            "pib_share_regiao_pct",
            F.round(
                F.col("pib_total")
                / F.sum("pib_total").over(Window.partitionBy("regiao_sigla"))
                * 100,
                4,
            ),
        )
        .select(
            # Chaves
            "municipio_key",
            "municipio_codigo",
            # Dimensões de análise
            "regiao_sigla",
            "uf_sigla",
            # Medidas
            "populacao",
            "pib_total",
            "pib_per_capita",
            "taxa_alfabetizacao",
            # Referências temporais
            "ano_censo",
            "ano_pib",
            "ano_alfabetizacao",
            # Rankings
            "pib_rank_nacional",
            "pib_rank_regional",
            "pop_rank_nacional",
            # Participação regional
            "pib_share_regiao_pct",
            # Metadados
            F.current_timestamp().alias("gold_processed_at"),
        )
    )

    write_delta(
        df_fct,
        GOLD_FCT_INDICADORES,
        mode="overwrite",
        zorder_cols=["municipio_codigo", "regiao_sigla"],
    )
    count = df_fct.count()
    logger.info("fct_indicadores salva em '%s'. Registros: %d", GOLD_FCT_INDICADORES, count)
    return df_fct


# ---------------------------------------------------------------------------
# Mart: Ranking
# ---------------------------------------------------------------------------

def build_mart_ranking(
    spark: SparkSession,
    skip_postgres: bool = False,
) -> DataFrame:
    """
    Constrói o mart analítico de ranking de municípios.

    Contém:
    - Top 10 e Bottom 10 por PIB per capita, por região.
    - Agregações por UF: total_populacao, media_pib_per_capita, media_alfabetizacao,
      contagem de municípios.
    - Persiste também em PostgreSQL (schema ibge_dw.gold) para consumo pelo Grafana.

    Parâmetros
    ----------
    spark : SparkSession
    skip_postgres : bool
        Se True, pula a escrita no PostgreSQL (útil para dev/test sem banco disponível).

    Retorno
    -------
    DataFrame do mart de ranking por município.
    """
    logger.info("Construindo Gold: mart_ranking...")

    df_fct = read_delta(spark, GOLD_FCT_INDICADORES)

    # -----------------------------------------------------------------------
    # 1. Top 10 / Bottom 10 por região — PIB per capita
    # -----------------------------------------------------------------------
    w_reg = Window.partitionBy("regiao_sigla").orderBy(F.desc("pib_per_capita"))

    df_ranked = (
        df_fct
        .filter(F.col("pib_per_capita").isNotNull())
        .withColumn("rank_regiao", F.rank().over(w_reg))
        .withColumn(
            "ranking_type",
            F.when(F.col("rank_regiao") <= 10, "top10")
            .when(
                F.col("rank_regiao") > (
                    F.count("municipio_codigo").over(Window.partitionBy("regiao_sigla")) - 10
                ),
                "bottom10",
            )
            .otherwise(None),
        )
        .filter(F.col("ranking_type").isNotNull())
    )

    df_mart_municipio = df_ranked.select(
        "municipio_codigo",
        "regiao_sigla",
        "uf_sigla",
        "populacao",
        "pib_total",
        "pib_per_capita",
        "taxa_alfabetizacao",
        "pib_rank_nacional",
        "pib_rank_regional",
        "rank_regiao",
        "ranking_type",
        F.current_timestamp().alias("mart_processed_at"),
    )

    # -----------------------------------------------------------------------
    # 2. Agregações por UF
    # -----------------------------------------------------------------------
    df_agg_uf = (
        df_fct
        .groupBy("uf_sigla", "regiao_sigla")
        .agg(
            F.sum("populacao").alias("total_populacao"),
            F.round(F.avg("pib_per_capita"), 2).alias("media_pib_per_capita"),
            F.round(F.avg("taxa_alfabetizacao"), 4).alias("media_alfabetizacao"),
            F.count("municipio_codigo").alias("total_municipios"),
            F.sum("pib_total").alias("pib_total_uf"),
            F.max("pib_per_capita").alias("max_pib_per_capita"),
            F.min("pib_per_capita").alias("min_pib_per_capita"),
        )
        .withColumn("mart_processed_at", F.current_timestamp())
    )

    # -----------------------------------------------------------------------
    # 3. Salva mart ranking municípios no Delta gold
    # -----------------------------------------------------------------------
    write_delta(
        df_mart_municipio,
        GOLD_MART_RANKING,
        mode="overwrite",
        partition_cols=["regiao_sigla"],
    )
    logger.info("mart_ranking salvo em '%s'", GOLD_MART_RANKING)

    # -----------------------------------------------------------------------
    # 4. Salva agregação UF no Delta gold
    # -----------------------------------------------------------------------
    uf_agg_path = f"{GOLD_BASE}/mart_ranking_uf/"
    write_delta(df_agg_uf, uf_agg_path, mode="overwrite", partition_cols=["regiao_sigla"])
    logger.info("mart_ranking_uf salvo em '%s'", uf_agg_path)

    # -----------------------------------------------------------------------
    # 5. Persiste no PostgreSQL para Grafana
    # -----------------------------------------------------------------------
    if not skip_postgres:
        _write_postgres(df_mart_municipio, "gold.mart_ranking_municipio")
        _write_postgres(df_agg_uf, "gold.mart_ranking_uf")

    return df_mart_municipio


# ---------------------------------------------------------------------------
# PostgreSQL helper
# ---------------------------------------------------------------------------

def _write_postgres(df: DataFrame, table: str) -> None:
    """
    Escreve DataFrame no PostgreSQL via JDBC.

    Parâmetros
    ----------
    df : DataFrame
    table : str
        Nome da tabela no formato 'schema.table' (ex: 'gold.mart_ranking_municipio').
    """
    try:
        logger.info("Escrevendo '%s' no PostgreSQL (%s)...", table, PG_JDBC_URL)
        df.write.format("jdbc").options(
            url=PG_JDBC_URL,
            dbtable=table,
            user=PG_USER,
            password=PG_PASSWORD,
            driver="org.postgresql.Driver",
        ).mode("overwrite").save()
        logger.info("Tabela '%s' persistida no PostgreSQL com sucesso.", table)
    except Exception as exc:  # noqa: BLE001
        logger.error("Falha ao escrever no PostgreSQL tabela '%s': %s", table, exc)
        raise


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    """
    Ponto de entrada principal do job Gold.

    Retorno
    -------
    int
        0 em caso de sucesso, 1 em caso de falha.
    """
    parser = argparse.ArgumentParser(description="IBGE Gold Transform Job")
    parser.add_argument("--env", type=str, default="prod", choices=["dev", "staging", "prod"])
    parser.add_argument(
        "--skip-postgres",
        action="store_true",
        default=False,
        help="Pula a escrita no PostgreSQL (útil para ambientes sem banco).",
    )
    args = parser.parse_args()

    logger.info("Iniciando IBGE Gold Transform | env=%s | skip_postgres=%s", args.env, args.skip_postgres)
    start = time.time()

    spark = get_spark_session(
        app_name="IBGE-Gold-Transform",
        extra_configs={
            "spark.app.env": args.env,
            # PostgreSQL JDBC driver
            "spark.jars.packages": (
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
                "org.postgresql:postgresql:42.7.3"
            ),
        },
    )

    try:
        build_dim_municipio(spark)
        build_fct_indicadores(spark)
        build_mart_ranking(spark, skip_postgres=args.skip_postgres)

        logger.info("Gold Transform concluído em %.2fs", time.time() - start)
        return 0
    except Exception as exc:
        logger.error("Falha no Gold Transform: %s", exc, exc_info=True)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
