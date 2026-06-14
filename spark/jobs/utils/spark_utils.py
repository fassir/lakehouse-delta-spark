"""
Utilitários Spark para o projeto lakehouse-delta-spark.
Fornece funções reutilizáveis para criação de SparkSession, leitura/escrita Delta Lake,
operações de manutenção (VACUUM, history) e configuração MinIO/S3A.

Compatibilidade: Spark 3.5 + Delta Lake 3.1
"""

import logging
import os
from typing import Optional

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


def get_spark_session(app_name: str, extra_configs: Optional[dict] = None) -> SparkSession:
    """
    Cria e retorna uma SparkSession configurada para Delta Lake + MinIO (S3A).

    Parâmetros
    ----------
    app_name : str
        Nome da aplicação Spark.
    extra_configs : dict, optional
        Configurações adicionais a mesclar com as padrão (chave -> valor).

    Retorno
    -------
    SparkSession
        Sessão configurada e pronta para uso.
    """
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # MinIO / S3A
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.jars.packages",
            (
                "io.delta:delta-spark_2.12:3.1.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262"
            ),
        )
        # Delta Lake otimizações
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    )

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession '%s' criada com sucesso. App ID: %s", app_name, spark.sparkContext.applicationId)
    return spark


def read_delta(
    spark: SparkSession,
    path: str,
    version: Optional[int] = None,
    timestamp: Optional[str] = None,
) -> DataFrame:
    """
    Lê uma Delta table com suporte a time travel.

    Parâmetros
    ----------
    spark : SparkSession
    path : str
        Caminho S3A da Delta table (ex: s3a://ibge-bronze/localidades/).
    version : int, optional
        Versão específica para time travel por número de versão.
    timestamp : str, optional
        Timestamp para time travel (formato ISO 8601, ex: '2024-01-01T00:00:00').

    Retorno
    -------
    DataFrame
    """
    reader = spark.read.format("delta")

    if version is not None:
        reader = reader.option("versionAsOf", version)
        logger.info("Lendo Delta table '%s' na versão %d", path, version)
    elif timestamp is not None:
        reader = reader.option("timestampAsOf", timestamp)
        logger.info("Lendo Delta table '%s' no timestamp %s", path, timestamp)
    else:
        logger.info("Lendo Delta table '%s' (versão atual)", path)

    df = reader.load(path)
    logger.debug("Schema da tabela '%s': %s", path, df.schema.simpleString())
    return df


def write_delta(
    df: DataFrame,
    path: str,
    mode: str = "overwrite",
    partition_cols: Optional[list] = None,
    zorder_cols: Optional[list] = None,
    merge_schema: bool = False,
) -> None:
    """
    Escreve um DataFrame como Delta table com suporte a particionamento e ZORDER.

    Parâmetros
    ----------
    df : DataFrame
    path : str
        Caminho S3A de destino.
    mode : str
        Modo de escrita: 'overwrite', 'append' ou 'merge'.
    partition_cols : list, optional
        Colunas de particionamento.
    zorder_cols : list, optional
        Colunas para otimização ZORDER (aplicada após escrita via OPTIMIZE).
    merge_schema : bool
        Se True, permite evolução de schema (mergeSchema).
    """
    writer = df.write.format("delta").mode(mode)

    if merge_schema:
        writer = writer.option("mergeSchema", "true")

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
        logger.info(
            "Escrevendo Delta table em '%s' com particionamento por %s (mode=%s)",
            path, partition_cols, mode,
        )
    else:
        logger.info("Escrevendo Delta table em '%s' (mode=%s)", path, mode)

    writer.save(path)
    logger.info("Escrita concluída em '%s'", path)

    if zorder_cols:
        _apply_zorder(df.sparkSession, path, zorder_cols)


def _apply_zorder(spark: SparkSession, path: str, zorder_cols: list) -> None:
    """
    Aplica OPTIMIZE com ZORDER na Delta table após a escrita.

    Parâmetros
    ----------
    spark : SparkSession
    path : str
        Caminho S3A da Delta table.
    zorder_cols : list
        Colunas para ZORDER.
    """
    cols_str = ", ".join(zorder_cols)
    try:
        spark.sql(f"OPTIMIZE delta.`{path}` ZORDER BY ({cols_str})")
        logger.info("OPTIMIZE ZORDER aplicado em '%s' por [%s]", path, cols_str)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Falha ao aplicar ZORDER em '%s': %s", path, exc)


def vacuum_delta(
    spark: SparkSession,
    path: str,
    retention_hours: int = 168,
) -> None:
    """
    Executa VACUUM na Delta table para remover arquivos obsoletos.

    Parâmetros
    ----------
    spark : SparkSession
    path : str
        Caminho S3A da Delta table.
    retention_hours : int
        Horas de retenção (padrão: 168h = 7 dias).
        Atenção: valores < 168h desabilitam a proteção padrão do Delta Lake.
    """
    logger.info("Iniciando VACUUM em '%s' com retenção de %dh", path, retention_hours)
    try:
        spark.sql(
            f"VACUUM delta.`{path}` RETAIN {retention_hours} HOURS"
        )
        logger.info("VACUUM concluído em '%s'", path)
    except Exception as exc:  # noqa: BLE001
        logger.error("Erro ao executar VACUUM em '%s': %s", path, exc)
        raise


def get_delta_history(spark: SparkSession, path: str) -> DataFrame:
    """
    Retorna o histórico de versões (commits) de uma Delta table.

    Parâmetros
    ----------
    spark : SparkSession
    path : str
        Caminho S3A da Delta table.

    Retorno
    -------
    DataFrame
        DataFrame com colunas: version, timestamp, userId, userName, operation,
        operationParameters, job, notebook, clusterId, readVersion,
        isolationLevel, isBlindAppend, operationMetrics, userMetadata.
    """
    logger.info("Obtendo histórico da Delta table '%s'", path)
    history_df = spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
    return history_df


def get_table_stats(spark: SparkSession, path: str) -> dict:
    """
    Retorna estatísticas básicas de uma Delta table.

    Parâmetros
    ----------
    spark : SparkSession
    path : str
        Caminho S3A da Delta table.

    Retorno
    -------
    dict
        Dicionário com: row_count, num_files, size_bytes, last_modified.
    """
    try:
        detail_df = spark.sql(f"DESCRIBE DETAIL delta.`{path}`")
        row = detail_df.first()
        stats = {
            "num_files": row["numFiles"] if row else None,
            "size_bytes": row["sizeInBytes"] if row else None,
            "last_modified": str(row["lastModified"]) if row else None,
        }
        df = spark.read.format("delta").load(path)
        stats["row_count"] = df.count()
        logger.info("Estatísticas de '%s': %s", path, stats)
        return stats
    except Exception as exc:  # noqa: BLE001
        logger.warning("Não foi possível obter estatísticas de '%s': %s", path, exc)
        return {}
