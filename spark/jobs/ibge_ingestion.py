"""
Job PySpark: ibge_ingestion.py
Descrição: Ingere dados das 4 APIs do IBGE e salva em Delta Lake (camada bronze) no MinIO.
Camada: Bronze
Formato: Delta Lake

Uso:
    spark-submit ibge_ingestion.py [--datasets municipios,pib,populacao,alfabetizacao] [--env prod]

Dependências:
    - delta-spark 3.1.0
    - hadoop-aws 3.3.4
    - aws-java-sdk-bundle 1.12.262
"""

import argparse
import logging
import os
import sys
import time
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from utils.spark_utils import get_spark_session, write_delta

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
IBGE_LOCALIDADES_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
IBGE_PIB_URL = "https://apisidra.ibge.gov.br/values/t/5938/n6/all/v/37,543/p/last"
IBGE_POPULACAO_URL = "https://apisidra.ibge.gov.br/values/t/4714/n6/all/v/93/p/last"
IBGE_ALFABETIZACAO_URL = (
    "https://servicodados.ibge.gov.br/api/v3/agregados/9543"
    "/periodos/2022/variaveis/1648?localidades=N6[all]"
)

BRONZE_BASE = "s3a://ibge-bronze"
METADATA_PATH = f"{BRONZE_BASE}/_metadata/ingestion_log/"

REQUEST_TIMEOUT = 60  # segundos


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _http_get(url: str) -> Any:
    """Executa GET HTTP com timeout e raise para status não-2xx."""
    logger.info("GET %s", url)
    response = requests.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.json()


def _clean_numeric(value: Optional[str]) -> Optional[str]:
    """
    Normaliza string numérica do SIDRA para formato Python.
    Remove separador de milhar (.) e substitui vírgula decimal por ponto.
    Retorna None se o valor for inválido ('...', '-', vazio, etc.).
    """
    if value is None:
        return None
    value = str(value).strip()
    if value in ("...", "-", "", "X", "C", "E", "F"):
        return None
    # Remove ponto de milhar e troca vírgula por ponto
    value = value.replace(".", "").replace(",", ".")
    try:
        Decimal(value)
        return value
    except InvalidOperation:
        return None


def _batch_id() -> str:
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# Fetch: Localidades (Municípios)
# ---------------------------------------------------------------------------

def fetch_localidades(spark: SparkSession) -> DataFrame:
    """
    Ingere dados de localidades (municípios) da API IBGE e salva na camada bronze.

    Endpoint: https://servicodados.ibge.gov.br/api/v1/localidades/municipios
    Destino: s3a://ibge-bronze/localidades/
    Particionamento: regiao_sigla

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema plano de localidades.
    """
    logger.info("Iniciando ingestão de localidades (municípios)...")
    raw: List[Dict] = _http_get(IBGE_LOCALIDADES_URL)
    logger.info("Total de municípios recebidos: %d", len(raw))

    ingested_at = F.current_timestamp()
    batch = _batch_id()

    records = []
    for item in raw:
        microrregiao = item.get("microrregiao") or {}
        mesorregiao = microrregiao.get("mesorregiao") or {}
        uf = mesorregiao.get("UF") or {}
        regiao = uf.get("regiao") or {}

        records.append((
            str(item.get("id", "")),
            item.get("nome", ""),
            str(microrregiao.get("id", "")),
            microrregiao.get("nome", ""),
            str(mesorregiao.get("id", "")),
            mesorregiao.get("nome", ""),
            str(uf.get("id", "")),
            uf.get("sigla", ""),
            uf.get("nome", ""),
            str(regiao.get("id", "")),
            regiao.get("sigla", ""),
            regiao.get("nome", ""),
        ))

    schema = StructType([
        StructField("municipio_id", StringType(), False),
        StructField("municipio_nome", StringType(), True),
        StructField("microrregiao_id", StringType(), True),
        StructField("microrregiao_nome", StringType(), True),
        StructField("mesorregiao_id", StringType(), True),
        StructField("mesorregiao_nome", StringType(), True),
        StructField("uf_id", StringType(), True),
        StructField("uf_sigla", StringType(), True),
        StructField("uf_nome", StringType(), True),
        StructField("regiao_id", StringType(), True),
        StructField("regiao_sigla", StringType(), True),
        StructField("regiao_nome", StringType(), True),
    ])

    df = (
        spark.createDataFrame(records, schema=schema)
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_api", F.lit(IBGE_LOCALIDADES_URL))
        .withColumn("batch_id", F.lit(batch))
    )

    path = f"{BRONZE_BASE}/localidades/"
    write_delta(df, path, mode="overwrite", partition_cols=["regiao_sigla"])
    logger.info("Localidades salvas em '%s'. Registros: %d", path, df.count())
    return df


# ---------------------------------------------------------------------------
# Fetch: PIB Municipal
# ---------------------------------------------------------------------------

def fetch_pib_municipal(spark: SparkSession) -> DataFrame:
    """
    Ingere dados de PIB municipal do SIDRA IBGE e salva na camada bronze.

    Endpoint: https://apisidra.ibge.gov.br/values/t/5938/n6/all/v/37,543/p/last
    Variável 37  = PIB total (R$ mil)
    Variável 543 = PIB per capita (R$)
    Destino: s3a://ibge-bronze/pib/
    Particionamento: ano_referencia

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema pivotado de PIB.
    """
    logger.info("Iniciando ingestão de PIB municipal...")
    raw: List[Dict] = _http_get(IBGE_PIB_URL)

    if not raw:
        raise ValueError("API PIB retornou lista vazia.")

    # Primeira linha é o cabeçalho descritivo do SIDRA — descarta
    header = raw[0]
    logger.debug("Header SIDRA PIB: %s", header)
    data = raw[1:]
    logger.info("Registros PIB recebidos (sem header): %d", len(data))

    # Organiza por município: {cod: {nome, ano, pib_total, pib_per_capita}}
    municipios: Dict[str, Dict] = {}
    for row in data:
        cod = str(row.get("D1C", row.get("Município (Código)", ""))).strip()
        nome = str(row.get("D1N", row.get("Município", ""))).strip()
        variavel_cod = str(row.get("D3C", row.get("Variável (Código)", ""))).strip()
        valor_raw = str(row.get("V", row.get("Valor", ""))).strip()
        ano = str(row.get("D2C", row.get("Ano", ""))).strip()

        valor = _clean_numeric(valor_raw)
        if cod not in municipios:
            municipios[cod] = {"municipio_nome": nome, "ano_referencia": ano}

        if variavel_cod == "37":
            municipios[cod]["pib_total"] = valor
        elif variavel_cod == "543":
            municipios[cod]["pib_per_capita"] = valor

    records = []
    for cod, info in municipios.items():
        records.append((
            cod,
            info.get("municipio_nome", ""),
            info.get("pib_total"),
            info.get("pib_per_capita"),
            int(info["ano_referencia"]) if info.get("ano_referencia", "").isdigit() else None,
        ))

    schema = StructType([
        StructField("municipio_codigo", StringType(), False),
        StructField("municipio_nome", StringType(), True),
        StructField("pib_total", StringType(), True),       # cast abaixo
        StructField("pib_per_capita", StringType(), True),  # cast abaixo
        StructField("ano_referencia", IntegerType(), True),
    ])

    df = (
        spark.createDataFrame(records, schema=schema)
        .withColumn("pib_total", F.col("pib_total").cast(DecimalType(20, 2)))
        .withColumn("pib_per_capita", F.col("pib_per_capita").cast(DecimalType(18, 2)))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_api", F.lit(IBGE_PIB_URL))
        .withColumn("batch_id", F.lit(_batch_id()))
    )

    path = f"{BRONZE_BASE}/pib/"
    write_delta(df, path, mode="overwrite", partition_cols=["ano_referencia"])
    logger.info("PIB salvo em '%s'. Registros: %d", path, df.count())
    return df


# ---------------------------------------------------------------------------
# Fetch: População (Censo 2022)
# ---------------------------------------------------------------------------

def fetch_populacao(spark: SparkSession) -> DataFrame:
    """
    Ingere dados de população residente do Censo 2022 (SIDRA IBGE).

    Endpoint: https://apisidra.ibge.gov.br/values/t/4714/n6/all/v/93/p/last
    Destino: s3a://ibge-bronze/populacao/

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema de população.
    """
    logger.info("Iniciando ingestão de população (Censo 2022)...")
    raw: List[Dict] = _http_get(IBGE_POPULACAO_URL)

    if not raw:
        raise ValueError("API População retornou lista vazia.")

    # Primeira linha é header
    data = raw[1:]
    logger.info("Registros População recebidos (sem header): %d", len(data))

    records = []
    for row in data:
        cod = str(row.get("D1C", row.get("Município (Código)", ""))).strip()
        nome = str(row.get("D1N", row.get("Município", ""))).strip()
        valor_raw = str(row.get("V", row.get("Valor", ""))).strip()
        ano_raw = str(row.get("D2C", row.get("Ano", ""))).strip()

        pop = _clean_numeric(valor_raw)
        ano = int(ano_raw) if ano_raw.isdigit() else None

        records.append((cod, nome, pop, ano))

    schema = StructType([
        StructField("municipio_codigo", StringType(), False),
        StructField("municipio_nome", StringType(), True),
        StructField("populacao_raw", StringType(), True),
        StructField("ano_censo", IntegerType(), True),
    ])

    df = (
        spark.createDataFrame(records, schema=schema)
        .withColumn("populacao", F.col("populacao_raw").cast(LongType()))
        .drop("populacao_raw")
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_api", F.lit(IBGE_POPULACAO_URL))
        .withColumn("batch_id", F.lit(_batch_id()))
    )

    path = f"{BRONZE_BASE}/populacao/"
    write_delta(df, path, mode="overwrite")
    logger.info("População salva em '%s'. Registros: %d", path, df.count())
    return df


# ---------------------------------------------------------------------------
# Fetch: Alfabetização
# ---------------------------------------------------------------------------

def fetch_alfabetizacao(spark: SparkSession) -> DataFrame:
    """
    Ingere dados de taxa de alfabetização da API IBGE Agregados.

    Endpoint: https://servicodados.ibge.gov.br/api/v3/agregados/9543/periodos/2022/variaveis/1648?localidades=N6[all]
    Destino: s3a://ibge-bronze/alfabetizacao/

    Parâmetros
    ----------
    spark : SparkSession

    Retorno
    -------
    DataFrame com schema de alfabetização.
    """
    logger.info("Iniciando ingestão de alfabetização...")
    raw: List[Dict] = _http_get(IBGE_ALFABETIZACAO_URL)

    if not raw:
        raise ValueError("API Alfabetização retornou lista vazia.")

    records = []
    for variavel in raw:
        resultados = variavel.get("resultados", [])
        for resultado in resultados:
            series = resultado.get("series", [])
            for serie in series:
                localidade = serie.get("localidade", {})
                mun_id = str(localidade.get("id", "")).strip()
                mun_nome = str(localidade.get("nome", "")).strip()

                # série de período -> valor (pode ter múltiplos anos)
                serie_valores = serie.get("serie", {})
                for periodo, valor_raw in serie_valores.items():
                    valor = _clean_numeric(str(valor_raw))
                    ano = int(periodo) if str(periodo).isdigit() else None
                    records.append((mun_id, mun_nome, valor, ano))

    schema = StructType([
        StructField("municipio_id", StringType(), False),
        StructField("municipio_nome", StringType(), True),
        StructField("taxa_alfabetizacao_raw", StringType(), True),
        StructField("ano_referencia", IntegerType(), True),
    ])

    df = (
        spark.createDataFrame(records, schema=schema)
        .withColumn("taxa_alfabetizacao", F.col("taxa_alfabetizacao_raw").cast(DecimalType(5, 2)))
        .drop("taxa_alfabetizacao_raw")
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_api", F.lit(IBGE_ALFABETIZACAO_URL))
        .withColumn("batch_id", F.lit(_batch_id()))
    )

    path = f"{BRONZE_BASE}/alfabetizacao/"
    write_delta(df, path, mode="overwrite")
    logger.info("Alfabetização salva em '%s'. Registros: %d", path, df.count())
    return df


# ---------------------------------------------------------------------------
# Metadata Logging
# ---------------------------------------------------------------------------

def log_ingestion_metadata(
    spark: SparkSession,
    dataset_name: str,
    records_count: int,
    path: str,
    duration_seconds: float,
    status: str = "SUCCESS",
    error_message: Optional[str] = None,
) -> None:
    """
    Salva metadados de ingestão na camada bronze (_metadata).

    Parâmetros
    ----------
    spark : SparkSession
    dataset_name : str
        Nome do dataset ingerido (ex: 'localidades', 'pib').
    records_count : int
        Número de registros processados.
    path : str
        Caminho Delta de destino.
    duration_seconds : float
        Duração da ingestão em segundos.
    status : str
        'SUCCESS' ou 'FAILURE'.
    error_message : str, optional
        Mensagem de erro em caso de falha.
    """
    schema = StructType([
        StructField("dataset_name", StringType(), False),
        StructField("records_count", IntegerType(), True),
        StructField("path", StringType(), True),
        StructField("duration_seconds", StringType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("spark_app_id", StringType(), True),
        StructField("status", StringType(), True),
        StructField("error_message", StringType(), True),
    ])

    record = [(
        dataset_name,
        records_count,
        path,
        str(round(duration_seconds, 3)),
        None,  # será substituído por current_timestamp()
        spark.sparkContext.applicationId,
        status,
        error_message,
    )]

    df = (
        spark.createDataFrame(record, schema=schema)
        .withColumn("ingested_at", F.current_timestamp())
    )

    write_delta(df, METADATA_PATH, mode="append")
    logger.info(
        "Metadados registrados: dataset=%s status=%s records=%d duration=%.2fs",
        dataset_name, status, records_count, duration_seconds,
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _run_dataset(
    name: str,
    func,
    spark: SparkSession,
) -> None:
    """Executa a função de ingestão de um dataset com logging de metadados."""
    path_map = {
        "localidades": f"{BRONZE_BASE}/localidades/",
        "pib": f"{BRONZE_BASE}/pib/",
        "populacao": f"{BRONZE_BASE}/populacao/",
        "alfabetizacao": f"{BRONZE_BASE}/alfabetizacao/",
    }
    start = time.time()
    try:
        df = func(spark)
        duration = time.time() - start
        count = df.count()
        log_ingestion_metadata(spark, name, count, path_map[name], duration, "SUCCESS")
    except Exception as exc:
        duration = time.time() - start
        logger.error("Falha ao ingerir '%s': %s", name, exc, exc_info=True)
        log_ingestion_metadata(spark, name, 0, path_map.get(name, ""), duration, "FAILURE", str(exc))
        raise


def main() -> int:
    """
    Ponto de entrada principal.

    Retorno
    -------
    int
        0 em caso de sucesso, 1 em caso de falha.
    """
    parser = argparse.ArgumentParser(description="IBGE Bronze Ingestion Job")
    parser.add_argument(
        "--datasets",
        type=str,
        default="all",
        help="Datasets a ingerir, separados por vírgula: localidades,pib,populacao,alfabetizacao (default: all)",
    )
    parser.add_argument(
        "--env",
        type=str,
        default="prod",
        choices=["dev", "staging", "prod"],
        help="Ambiente de execução (default: prod)",
    )
    args = parser.parse_args()

    all_datasets = ["localidades", "pib", "populacao", "alfabetizacao"]
    if args.datasets == "all":
        selected = all_datasets
    else:
        selected = [d.strip() for d in args.datasets.split(",")]
        invalid = set(selected) - set(all_datasets)
        if invalid:
            logger.error("Datasets inválidos: %s. Válidos: %s", invalid, all_datasets)
            return 1

    logger.info("Iniciando IBGE Bronze Ingestion | env=%s | datasets=%s", args.env, selected)

    spark = get_spark_session(
        app_name="IBGE-Bronze-Ingestion",
        extra_configs={"spark.app.env": args.env},
    )

    dataset_funcs = {
        "localidades": fetch_localidades,
        "pib": fetch_pib_municipal,
        "populacao": fetch_populacao,
        "alfabetizacao": fetch_alfabetizacao,
    }

    errors: List[str] = []
    for name in selected:
        try:
            _run_dataset(name, dataset_funcs[name], spark)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{name}: {exc}")

    spark.stop()

    if errors:
        logger.error("Ingestão concluída com erros: %s", errors)
        return 1

    logger.info("Ingestão concluída com sucesso. Datasets: %s", selected)
    return 0


if __name__ == "__main__":
    sys.exit(main())
