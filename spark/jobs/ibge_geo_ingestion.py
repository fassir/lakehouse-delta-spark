"""
Job PySpark: ibge_geo_ingestion.py
Descrição: Ingere polígonos municipais da API de Malhas do IBGE e salva em Delta Lake bronze.
           Depois popula PostgreSQL (PostGIS) com geometrias validadas.

API utilizada: https://servicodados.ibge.gov.br/api/v3/malhas/municipios/{cod}?formato=application/vnd.geo+json
               https://servicodados.ibge.gov.br/api/v3/malhas/estados/{uf_id}/municipios?formato=application/vnd.geo+json

Estratégia: buscar por estado (27 UFs) para reduzir número de requests de 5570 para 27.

Uso:
    python ibge_geo_ingestion.py [--states AC SP RJ ...] [--skip-delta] [--only-silver] [--only-gold]

Dependências:
    pyspark, delta-spark, psycopg2-binary, requests
"""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("ibge_geo_ingestion")

# ---------------------------------------------------------------------------
# Constantes
# ---------------------------------------------------------------------------
UF_IDS = {
    "AC": 12, "AL": 27, "AP": 16, "AM": 13, "BA": 29, "CE": 23, "DF": 53,
    "ES": 32, "GO": 52, "MA": 21, "MT": 51, "MS": 50, "MG": 31, "PA": 15,
    "PB": 25, "PR": 41, "PE": 26, "PI": 22, "RJ": 33, "RN": 24, "RS": 43,
    "RO": 11, "RR": 14, "SC": 42, "SP": 35, "SE": 28, "TO": 17,
}

MALHAS_BASE = "https://servicodados.ibge.gov.br/api/v3/malhas"

# Schema Delta / Spark
GEO_SCHEMA = StructType([
    StructField("municipio_codigo", StringType(), False),
    StructField("geojson_raw",       StringType(), False),   # JSON serializado
    StructField("geometry_type",     StringType(), True),
    StructField("num_polygons",      IntegerType(), True),
    StructField("num_points",        IntegerType(), True),
    StructField("uf_sigla",          StringType(), True),
    StructField("ingested_at",       TimestampType(), True),
    StructField("api_source",        StringType(), True),
])

# ---------------------------------------------------------------------------
# Utilitários
# ---------------------------------------------------------------------------

def _count_points_in_geometry(geometry: dict) -> int:
    """Conta o total de pontos em uma geometria GeoJSON (MultiPolygon ou Polygon)."""
    total = 0
    gtype = geometry.get("type", "")
    coords = geometry.get("coordinates", [])

    if gtype == "MultiPolygon":
        for polygon in coords:
            for ring in polygon:
                total += len(ring)
    elif gtype == "Polygon":
        for ring in coords:
            total += len(ring)
    return total


def _count_polygons(geometry: dict) -> int:
    """Retorna o número de polígonos individuais na geometria."""
    gtype = geometry.get("type", "")
    if gtype == "MultiPolygon":
        return len(geometry.get("coordinates", []))
    elif gtype == "Polygon":
        return 1
    return 0


def _request_with_retry(url: str, max_retries: int = 3, timeout: int = 30) -> Optional[dict]:
    """GET com retry exponencial. Retorna JSON ou None se falhar."""
    for attempt in range(max_retries):
        try:
            resp = requests.get(url, timeout=timeout, headers={
                "Accept": "application/vnd.geo+json",
                "User-Agent": "ibge-lakehouse-geo/1.0",
            })
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.HTTPError as exc:
            logger.warning("HTTP %s para %s (tentativa %d/%d): %s",
                           exc.response.status_code, url, attempt + 1, max_retries, exc)
        except requests.exceptions.RequestException as exc:
            logger.warning("Erro de rede para %s (tentativa %d/%d): %s",
                           url, attempt + 1, max_retries, exc)

        if attempt < max_retries - 1:
            sleep_secs = 2 ** attempt  # backoff: 1s, 2s, 4s
            logger.info("Aguardando %ds antes de tentar novamente...", sleep_secs)
            time.sleep(sleep_secs)

    logger.error("Todas as %d tentativas falharam para %s", max_retries, url)
    return None


# ---------------------------------------------------------------------------
# 1. Fetch por estado
# ---------------------------------------------------------------------------

def fetch_state_geometries(uf_sigla: str, uf_id: int) -> list:
    """
    Busca todos os polígonos municipais de um estado via API de Malhas em lote.

    Args:
        uf_sigla: Sigla da UF (ex: 'SP')
        uf_id:    Código numérico da UF no IBGE (ex: 35)

    Returns:
        Lista de dicts com campos:
            municipio_codigo, geojson_feature (str JSON), geometry_type,
            num_polygons, num_points, uf_sigla, ingested_at, api_source
    """
    url = f"{MALHAS_BASE}/estados/{uf_id}/municipios?formato=application/vnd.geo+json"
    logger.info("[%s] Buscando geometrias — %s", uf_sigla, url)

    data = _request_with_retry(url)
    if data is None:
        logger.error("[%s] Não foi possível obter dados. UF ignorada.", uf_sigla)
        return []

    features = data.get("features", [])
    if not features:
        logger.warning("[%s] GeoJSON sem features. UF ignorada.", uf_sigla)
        return []

    records = []
    ingested_at = datetime.now(tz=timezone.utc)
    api_source = url

    for feature in features:
        props = feature.get("properties", {})
        codarea = str(props.get("codarea", "")).strip()
        if not codarea:
            logger.debug("[%s] Feature sem codarea, ignorada: %s", uf_sigla, props)
            continue

        geometry = feature.get("geometry") or {}
        gtype = geometry.get("type", "")
        num_polygons = _count_polygons(geometry)
        num_points = _count_points_in_geometry(geometry)

        records.append({
            "municipio_codigo": codarea,
            "geojson_raw":      json.dumps(geometry, ensure_ascii=False),
            "geometry_type":    gtype,
            "num_polygons":     num_polygons,
            "num_points":       num_points,
            "uf_sigla":         uf_sigla,
            "ingested_at":      ingested_at,
            "api_source":       api_source,
        })

    logger.info("[%s] %d municípios extraídos.", uf_sigla, len(records))
    return records


# ---------------------------------------------------------------------------
# 2. Salvar Delta bronze
# ---------------------------------------------------------------------------

def save_bronze_delta(spark: SparkSession, records: list, output_path: str) -> None:
    """
    Salva os registros no Delta Lake (bronze), particionado por uf_sigla.

    Args:
        spark:       SparkSession ativa
        records:     Lista de dicts com geometrias brutas
        output_path: Caminho S3A para o diretório Delta (ex: 's3a://ibge-bronze/geometrias/')
    """
    if not records:
        logger.warning("Nenhum registro para salvar no Delta bronze.")
        return

    logger.info("Salvando %d registros em Delta: %s", len(records), output_path)

    # Converte timestamps para remover timezone (Spark TimestampType não aceita tz-aware por padrão)
    clean_records = []
    for r in records:
        rec = dict(r)
        if hasattr(rec["ingested_at"], "replace"):
            rec["ingested_at"] = rec["ingested_at"].replace(tzinfo=None)
        clean_records.append(rec)

    df = spark.createDataFrame(clean_records, schema=GEO_SCHEMA)

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("uf_sigla")
        .save(output_path)
    )
    logger.info("Delta bronze salvo com sucesso.")


# ---------------------------------------------------------------------------
# 3. Salvar PostgreSQL bronze
# ---------------------------------------------------------------------------

def save_bronze_postgres(records: list, conn_string: str) -> None:
    """
    Insere geometrias brutas em bronze.raw_municipio_geometries via psycopg2.
    Usa ON CONFLICT (municipio_codigo) DO UPDATE para upsert idempotente.

    Args:
        records:     Lista de dicts retornada por fetch_state_geometries()
        conn_string: String de conexão psycopg2 (ex: 'host=... dbname=ibge_dw ...')
    """
    if not records:
        logger.warning("Nenhum registro para inserir no PostgreSQL bronze.")
        return

    upsert_sql = """
        INSERT INTO bronze.raw_municipio_geometries
            (municipio_codigo, geojson_raw, geometry_type, num_polygons, num_points,
             ingested_at, api_source)
        VALUES
            (%(municipio_codigo)s, %(geojson_raw)s::jsonb, %(geometry_type)s,
             %(num_polygons)s, %(num_points)s, %(ingested_at)s, %(api_source)s)
        ON CONFLICT (municipio_codigo) DO UPDATE SET
            geojson_raw    = EXCLUDED.geojson_raw,
            geometry_type  = EXCLUDED.geometry_type,
            num_polygons   = EXCLUDED.num_polygons,
            num_points     = EXCLUDED.num_points,
            ingested_at    = EXCLUDED.ingested_at,
            api_source     = EXCLUDED.api_source
    """

    logger.info("Inserindo %d registros em bronze.raw_municipio_geometries...", len(records))

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, upsert_sql, records, page_size=200)
        conn.commit()

    logger.info("bronze.raw_municipio_geometries atualizado com sucesso.")


# ---------------------------------------------------------------------------
# 4. Processar silver (PostGIS)
# ---------------------------------------------------------------------------

SILVER_UPSERT_SQL = """
INSERT INTO silver.municipio_geometries (
    municipio_codigo,
    geom,
    centroid,
    centroid_lon,
    centroid_lat,
    area_km2,
    perimeter_km,
    bbox_west,
    bbox_east,
    bbox_north,
    bbox_south,
    num_polygons,
    num_points,
    shape_complexity,
    is_archipelago,
    is_valid,
    validation_error
)
SELECT
    %(codigo)s,
    -- Aplica ST_MakeValid para corrigir topologia se necessário
    CASE
        WHEN ST_IsValid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326))
        THEN ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)
        ELSE ST_MakeValid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326))
    END,
    ST_Centroid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    ST_X(ST_Centroid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326))),
    ST_Y(ST_Centroid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326))),
    -- Área em km² usando tipo geography para precisão geodésica real
    ROUND(
        (ST_Area(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)::geography) / 1e6)::numeric,
        4
    ),
    -- Perímetro em km
    ROUND(
        (ST_Perimeter(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)::geography) / 1000)::numeric,
        4
    ),
    -- Bounding box
    ST_XMin(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    ST_XMax(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    ST_YMax(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    ST_YMin(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    %(num_polygons)s,
    %(num_points)s,
    CASE
        WHEN %(num_points)s < 100 THEN 'simples'
        WHEN %(num_points)s < 500 THEN 'médio'
        ELSE 'complexo'
    END,
    %(num_polygons)s > 1,
    ST_IsValid(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326)),
    ST_IsValidReason(ST_SetSRID(ST_GeomFromGeoJSON(%(geojson)s::text), 4326))
ON CONFLICT (municipio_codigo) DO UPDATE SET
    geom             = EXCLUDED.geom,
    centroid         = EXCLUDED.centroid,
    centroid_lon     = EXCLUDED.centroid_lon,
    centroid_lat     = EXCLUDED.centroid_lat,
    area_km2         = EXCLUDED.area_km2,
    perimeter_km     = EXCLUDED.perimeter_km,
    bbox_west        = EXCLUDED.bbox_west,
    bbox_east        = EXCLUDED.bbox_east,
    bbox_north       = EXCLUDED.bbox_north,
    bbox_south       = EXCLUDED.bbox_south,
    num_polygons     = EXCLUDED.num_polygons,
    num_points       = EXCLUDED.num_points,
    shape_complexity = EXCLUDED.shape_complexity,
    is_archipelago   = EXCLUDED.is_archipelago,
    is_valid         = EXCLUDED.is_valid,
    validation_error = EXCLUDED.validation_error,
    processed_at     = NOW()
"""


def process_silver_geometries(conn_string: str) -> None:
    """
    Lê bronze.raw_municipio_geometries e processa geometrias com PostGIS para a camada silver.
    Corrige automaticamente geometrias inválidas com ST_MakeValid.

    Args:
        conn_string: String de conexão psycopg2
    """
    logger.info("Iniciando processamento silver de geometrias PostGIS...")

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT municipio_codigo, geojson_raw::text AS geojson,
                       num_polygons, num_points
                FROM bronze.raw_municipio_geometries
                ORDER BY municipio_codigo
            """)
            rows = cur.fetchall()

    logger.info("Processando %d geometrias para silver...", len(rows))

    errors = []
    processed = 0

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cur:
            for row in rows:
                params = {
                    "codigo":       row["municipio_codigo"],
                    "geojson":      row["geojson"],
                    "num_polygons": row["num_polygons"] or 1,
                    "num_points":   row["num_points"] or 0,
                }
                try:
                    cur.execute(SILVER_UPSERT_SQL, params)
                    processed += 1

                    if processed % 500 == 0:
                        conn.commit()
                        logger.info("  %d/%d geometrias processadas...", processed, len(rows))

                except Exception as exc:
                    logger.error(
                        "Erro ao processar município %s: %s",
                        row["municipio_codigo"], exc
                    )
                    errors.append({"codigo": row["municipio_codigo"], "erro": str(exc)})
                    conn.rollback()

        conn.commit()

    logger.info(
        "Silver concluído: %d processados, %d erros.",
        processed, len(errors)
    )

    if errors:
        logger.warning("Municípios com erro: %s", [e["codigo"] for e in errors])


# ---------------------------------------------------------------------------
# 5. Build gold.dim_municipio_geo
# ---------------------------------------------------------------------------

GOLD_UPSERT_SQL = """
INSERT INTO gold.dim_municipio_geo (
    municipio_key,
    municipio_codigo,
    municipio_nome,
    uf_sigla,
    uf_nome,
    regiao_nome,
    regiao_sigla,
    porte_municipio,
    nivel_desenvolvimento,
    centroid_lon,
    centroid_lat,
    geom,
    geojson,
    area_km2,
    perimeter_km,
    is_archipelago,
    shape_complexity,
    bbox_west,
    bbox_east,
    bbox_north,
    bbox_south,
    populacao,
    pib_per_capita,
    taxa_alfabetizacao,
    pib_rank_nacional,
    created_at
)
SELECT
    encode(sha256(s.municipio_codigo::bytea), 'hex') AS municipio_key,
    s.municipio_codigo,
    d.municipio_nome,
    COALESCE(s.uf_sigla, d.uf_sigla)            AS uf_sigla,
    d.uf_nome,
    d.regiao_nome,
    d.regiao_sigla,
    d.porte_municipio,
    d.nivel_desenvolvimento,
    s.centroid_lon,
    s.centroid_lat,
    s.geom,
    ST_AsGeoJSON(s.geom, 6)                      AS geojson,
    s.area_km2,
    s.perimeter_km,
    s.is_archipelago,
    s.shape_complexity,
    s.bbox_west,
    s.bbox_east,
    s.bbox_north,
    s.bbox_south,
    f.populacao,
    f.pib_per_capita,
    f.taxa_alfabetizacao,
    f.pib_rank_nacional,
    NOW()
FROM silver.municipio_geometries s
LEFT JOIN gold.dim_municipio d ON d.municipio_codigo = s.municipio_codigo
LEFT JOIN (
    SELECT
        municipio_codigo,
        MAX(populacao)          AS populacao,
        MAX(pib_per_capita)     AS pib_per_capita,
        MAX(taxa_alfabetizacao) AS taxa_alfabetizacao,
        MIN(pib_rank_nacional)  AS pib_rank_nacional
    FROM gold.fct_indicadores
    GROUP BY municipio_codigo
) f ON f.municipio_codigo = s.municipio_codigo
WHERE s.is_valid = TRUE OR s.geom IS NOT NULL
ON CONFLICT (municipio_key) DO UPDATE SET
    municipio_codigo      = EXCLUDED.municipio_codigo,
    municipio_nome        = EXCLUDED.municipio_nome,
    uf_sigla              = EXCLUDED.uf_sigla,
    uf_nome               = EXCLUDED.uf_nome,
    regiao_nome           = EXCLUDED.regiao_nome,
    regiao_sigla          = EXCLUDED.regiao_sigla,
    porte_municipio       = EXCLUDED.porte_municipio,
    nivel_desenvolvimento = EXCLUDED.nivel_desenvolvimento,
    centroid_lon          = EXCLUDED.centroid_lon,
    centroid_lat          = EXCLUDED.centroid_lat,
    geom                  = EXCLUDED.geom,
    geojson               = EXCLUDED.geojson,
    area_km2              = EXCLUDED.area_km2,
    perimeter_km          = EXCLUDED.perimeter_km,
    is_archipelago        = EXCLUDED.is_archipelago,
    shape_complexity      = EXCLUDED.shape_complexity,
    bbox_west             = EXCLUDED.bbox_west,
    bbox_east             = EXCLUDED.bbox_east,
    bbox_north            = EXCLUDED.bbox_north,
    bbox_south            = EXCLUDED.bbox_south,
    populacao             = EXCLUDED.populacao,
    pib_per_capita        = EXCLUDED.pib_per_capita,
    taxa_alfabetizacao    = EXCLUDED.taxa_alfabetizacao,
    pib_rank_nacional     = EXCLUDED.pib_rank_nacional,
    created_at            = NOW()
"""


def build_gold_geo(conn_string: str) -> None:
    """
    Constrói gold.dim_municipio_geo fazendo JOIN entre silver.municipio_geometries
    e gold.fct_indicadores para combinar geometrias com indicadores socioeconômicos.

    Serializa o GeoJSON com 6 casas decimais (~11cm de precisão).

    Args:
        conn_string: String de conexão psycopg2
    """
    logger.info("Construindo gold.dim_municipio_geo...")

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cur:
            cur.execute(GOLD_UPSERT_SQL)
            affected = cur.rowcount
        conn.commit()

    logger.info("gold.dim_municipio_geo: %d linhas inseridas/atualizadas.", affected)


# ---------------------------------------------------------------------------
# 6. Validação de qualidade geoespacial
# ---------------------------------------------------------------------------

def validate_geometries(conn_string: str) -> dict:
    """
    Executa checagens de qualidade nas geometrias silver e retorna relatório.

    Verifica:
        - Total de municípios com geometria
        - Geometrias inválidas (ST_IsValid = false)
        - Área calculada <= 0
        - Centróides nulos
        - Municípios com geometria inválida (lista)

    Returns:
        Dict com métricas de qualidade geoespacial.
    """
    logger.info("Validando qualidade das geometrias silver...")

    queries = {
        "total":            "SELECT COUNT(*) FROM silver.municipio_geometries",
        "invalidas":        "SELECT COUNT(*) FROM silver.municipio_geometries WHERE NOT is_valid",
        "area_zero":        "SELECT COUNT(*) FROM silver.municipio_geometries WHERE area_km2 <= 0",
        "centroid_nulo":    "SELECT COUNT(*) FROM silver.municipio_geometries WHERE centroid IS NULL",
        "invalidas_lista":  """
            SELECT municipio_codigo, validation_error
            FROM silver.municipio_geometries
            WHERE NOT is_valid
            LIMIT 20
        """,
    }

    report = {}

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cur:
            for key, sql in queries.items():
                try:
                    cur.execute(sql)
                    if key == "invalidas_lista":
                        report[key] = [
                            {"municipio_codigo": row[0], "motivo": row[1]}
                            for row in cur.fetchall()
                        ]
                    else:
                        report[key] = cur.fetchone()[0]
                except Exception as exc:
                    logger.warning("Query de validação '%s' falhou: %s", key, exc)
                    report[key] = None

    total = report.get("total") or 1  # evita divisão por zero
    invalidas = report.get("invalidas") or 0
    pct_invalidas = round(invalidas / total * 100, 2)

    report["pct_invalidas"] = pct_invalidas
    report["qualidade_ok"] = pct_invalidas <= 2.0  # tolerância de 2%

    logger.info(
        "Validação: total=%d, inválidas=%d (%.2f%%), área_zero=%d, centroid_nulo=%d — OK=%s",
        total, invalidas, pct_invalidas,
        report.get("area_zero", 0),
        report.get("centroid_nulo", 0),
        report["qualidade_ok"],
    )

    return report


# ---------------------------------------------------------------------------
# 7. Main — ponto de entrada com argparse
# ---------------------------------------------------------------------------

def _build_spark_session() -> SparkSession:
    """Cria SparkSession com suporte a Delta Lake e S3A."""
    spark = (
        SparkSession.builder
        .appName("ibge_geo_ingestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main() -> None:  # noqa: C901
    parser = argparse.ArgumentParser(
        description="Ingere polígonos municipais do IBGE (API de Malhas) no lakehouse."
    )
    parser.add_argument(
        "--states",
        nargs="+",
        default=list(UF_IDS.keys()),
        metavar="UF",
        help="Siglas das UFs a processar (padrão: todas). Ex: --states SP RJ MG",
    )
    parser.add_argument(
        "--skip-delta",
        action="store_true",
        default=False,
        help="Pular salvamento no Delta Lake (útil para testes com só PostgreSQL).",
    )
    parser.add_argument(
        "--only-silver",
        action="store_true",
        default=False,
        help="Executar apenas o processamento silver (assume bronze já preenchido).",
    )
    parser.add_argument(
        "--only-gold",
        action="store_true",
        default=False,
        help="Executar apenas a construção da gold dim.",
    )
    args = parser.parse_args()

    pg_conn = os.getenv(
        "POSTGRES_CONN",
        "host=postgres port=5432 dbname=ibge_dw user=dw_user password=dw_pass",
    )
    delta_output = os.getenv("DELTA_GEO_PATH", "s3a://ibge-bronze/geometrias/")

    # ── Modo only-gold ──────────────────────────────────────────────────────
    if args.only_gold:
        logger.info("Modo --only-gold: construindo gold.dim_municipio_geo...")
        build_gold_geo(pg_conn)
        return

    # ── Modo only-silver ────────────────────────────────────────────────────
    if args.only_silver:
        logger.info("Modo --only-silver: processando geometrias silver...")
        process_silver_geometries(pg_conn)
        report = validate_geometries(pg_conn)
        logger.info("Relatório de qualidade: %s", report)
        return

    # ── Fluxo completo ──────────────────────────────────────────────────────
    selected_ufs = {uf.upper(): UF_IDS[uf.upper()] for uf in args.states if uf.upper() in UF_IDS}
    if not selected_ufs:
        logger.error("Nenhuma UF válida especificada. UFs disponíveis: %s", list(UF_IDS.keys()))
        return

    logger.info("Iniciando ingestão geoespacial para %d UFs: %s",
                len(selected_ufs), list(selected_ufs.keys()))

    all_records: list = []

    for uf_sigla, uf_id in selected_ufs.items():
        records = fetch_state_geometries(uf_sigla, uf_id)
        if records:
            all_records.extend(records)
            # Salva bronze PostgreSQL por estado (para evitar perda em falhas parciais)
            save_bronze_postgres(records, pg_conn)

        # Rate limiting: 300ms entre requests de estado
        time.sleep(0.3)

    logger.info("Total de municípios coletados: %d", len(all_records))

    # Salvar Delta Lake (opcional)
    if not args.skip_delta and all_records:
        spark = _build_spark_session()
        try:
            save_bronze_delta(spark, all_records, delta_output)
        finally:
            spark.stop()

    # Processar silver com PostGIS
    logger.info("Processando camada silver com PostGIS...")
    process_silver_geometries(pg_conn)

    # Validar qualidade
    report = validate_geometries(pg_conn)
    logger.info("Relatório de qualidade geoespacial: %s", report)

    if not report.get("qualidade_ok", True):
        logger.error(
            "ATENÇÃO: %.2f%% de geometrias inválidas (limite: 2%%). "
            "Verifique silver.municipio_geometries.",
            report.get("pct_invalidas", 0),
        )

    # Construir gold
    logger.info("Construindo gold.dim_municipio_geo...")
    build_gold_geo(pg_conn)

    logger.info("Pipeline geoespacial concluído com sucesso.")


if __name__ == "__main__":
    main()
