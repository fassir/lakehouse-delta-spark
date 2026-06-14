"""
ibge_geo_queries.py — Queries analíticas geoespaciais de referência

Demonstra uso de PostGIS com dados municipais brasileiros.
Este arquivo serve como documentação executável e biblioteca de consultas
geoespaciais para uso com o lakehouse-delta-spark.

Dependências: psycopg2-binary

Uso:
    python ibge_geo_queries.py --query municipios_proximos_brasilia
    python ibge_geo_queries.py --query municipio_mais_proximo_capital
    python ibge_geo_queries.py --query maior_municipio_por_regiao
    python ibge_geo_queries.py --query municipios_complexos
    python ibge_geo_queries.py --query choropleth_pib
    python ibge_geo_queries.py --list        # lista todas as queries disponíveis

Variáveis de ambiente:
    POSTGRES_CONN: string de conexão psycopg2 (default: host=postgres ...)
"""

import argparse
import json
import logging
import os
from typing import Any

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("ibge_geo_queries")

# ---------------------------------------------------------------------------
# Queries analíticas geoespaciais
# ---------------------------------------------------------------------------

# Query 1: Municípios em raio de 100km de Brasília
# Usa ST_DWithin com ::geography para distância em metros (geodésica real)
QUERY_MUNICIPIOS_PROXIMOS_BRASILIA = """
SELECT
    m.municipio_nome,
    m.uf_sigla,
    ROUND(ST_Distance(
        m.centroid::geography,
        ST_SetSRID(ST_MakePoint(-47.8822, -15.7942), 4326)::geography
    ) / 1000, 1) AS distancia_km,
    m.populacao,
    m.pib_per_capita
FROM gold.dim_municipio_geo m
WHERE ST_DWithin(
    m.centroid::geography,
    ST_SetSRID(ST_MakePoint(-47.8822, -15.7942), 4326)::geography,
    100000  -- 100km em metros
)
ORDER BY distancia_km;
"""

# Query 2: Município mais próximo de cada capital estadual
# Usa ROW_NUMBER() com ST_Distance para encontrar vizinho mais próximo de cada capital
QUERY_MUNICIPIO_MAIS_PROXIMO_CAPITAL = """
WITH capitais AS (
    SELECT municipio_nome, centroid, uf_sigla
    FROM gold.dim_municipio_geo
    WHERE municipio_nome IN (
        'São Paulo', 'Rio de Janeiro', 'Brasília',
        'Salvador', 'Fortaleza', 'Belo Horizonte',
        'Manaus', 'Curitiba', 'Recife', 'Porto Alegre'
    )
),
ranked AS (
    SELECT
        c.municipio_nome  AS capital,
        m.municipio_nome  AS municipio_vizinho,
        m.uf_sigla,
        ROUND(
            ST_Distance(m.centroid::geography, c.centroid::geography) / 1000, 1
        ) AS distancia_km,
        ROW_NUMBER() OVER (
            PARTITION BY c.municipio_nome
            ORDER BY ST_Distance(m.centroid, c.centroid)
        ) AS rn
    FROM gold.dim_municipio_geo m
    CROSS JOIN capitais c
    WHERE m.municipio_nome != c.municipio_nome
)
SELECT capital, municipio_vizinho, uf_sigla, distancia_km
FROM ranked
WHERE rn = 1
ORDER BY capital;
"""

# Query 3: Maior município por área em cada região
# DISTINCT ON é idiomático no PostgreSQL para "primeiro por grupo"
QUERY_MAIOR_MUNICIPIO_POR_REGIAO = """
SELECT DISTINCT ON (regiao_nome)
    regiao_nome,
    municipio_nome,
    uf_sigla,
    ROUND(area_km2, 0)                                     AS area_km2,
    populacao,
    ROUND((populacao / NULLIF(area_km2, 0))::numeric, 2)   AS habitantes_por_km2
FROM gold.dim_municipio_geo
WHERE area_km2 IS NOT NULL
ORDER BY regiao_nome, area_km2 DESC;
"""

# Query 4: Municípios com geometria complexa (arquipélagos e ilhas)
# is_archipelago = TRUE indica municípios com múltiplos polígonos separados (ilhas)
QUERY_MUNICIPIOS_COMPLEXOS = """
SELECT
    municipio_nome,
    uf_sigla,
    regiao_nome,
    num_polygons,
    num_points,
    ROUND(area_km2, 2) AS area_km2,
    shape_complexity,
    is_archipelago
FROM gold.dim_municipio_geo
WHERE is_archipelago = TRUE
   OR shape_complexity = 'complexo'
ORDER BY num_polygons DESC, num_points DESC
LIMIT 20;
"""

# Query 5: Dados de choropleth — PIB per capita por município (para Grafana Geomap)
# Usa NTILE(5) para classificar em quintis nacionais de PIB
QUERY_CHOROPLETH_PIB = """
SELECT
    municipio_nome,
    uf_sigla,
    centroid_lon AS longitude,
    centroid_lat AS latitude,
    pib_per_capita,
    populacao,
    geojson,
    NTILE(5) OVER (ORDER BY pib_per_capita) AS quintil_pib
FROM gold.dim_municipio_geo
WHERE pib_per_capita IS NOT NULL
ORDER BY pib_per_capita DESC;
"""

# Query 6: Área total do Brasil e validação (deve ser ~8.510.000 km²)
QUERY_AREA_BRASIL = """
SELECT
    COUNT(*)                            AS total_municipios,
    ROUND(SUM(area_km2)::numeric, 0)    AS area_total_km2,
    ROUND(AVG(area_km2)::numeric, 2)    AS area_media_km2,
    MAX(area_km2)                       AS maior_municipio_km2,
    MIN(area_km2)                       AS menor_municipio_km2,
    COUNT(*) FILTER (WHERE is_archipelago) AS municipios_arquipelago,
    COUNT(*) FILTER (WHERE NOT is_valid)   AS geometrias_invalidas
FROM gold.dim_municipio_geo
WHERE area_km2 IS NOT NULL;
"""

# Query 7: Municípios que fazem fronteira com outro estado (bounding box sobrepostos)
# Observação: intersecção real requer ST_Intersects no contorno (mais lento sem índice de UF cruzado)
QUERY_MUNICIPIOS_FRONTEIRA_ESTADUAL = """
SELECT
    a.municipio_nome    AS municipio,
    a.uf_sigla          AS uf_origem,
    b.uf_sigla          AS uf_vizinha,
    ROUND(
        ST_Length(ST_Intersection(a.geom::geography, b.geom::geography)::geometry) / 1000, 2
    ) AS fronteira_compartilhada_km
FROM silver.municipio_geometries a
JOIN silver.municipio_geometries b
  ON a.uf_sigla != b.uf_sigla
 AND ST_Touches(a.geom, b.geom)
ORDER BY fronteira_compartilhada_km DESC
LIMIT 30;
"""

# Query 8: Municípios dentro de uma UF específica (parametrizada)
QUERY_MUNICIPIOS_POR_UF = """
SELECT
    m.municipio_nome,
    m.municipio_codigo,
    m.uf_sigla,
    m.centroid_lon,
    m.centroid_lat,
    ROUND(m.area_km2, 2) AS area_km2,
    m.populacao,
    m.pib_per_capita,
    m.shape_complexity,
    m.geojson
FROM gold.dim_municipio_geo m
WHERE m.uf_sigla = %(uf_sigla)s
ORDER BY m.municipio_nome;
"""

# Query 9: Resumo geoespacial por UF (para view vw_uf_geo_summary)
QUERY_UF_GEO_SUMMARY = """
SELECT
    uf_sigla,
    uf_nome,
    regiao_nome,
    COUNT(*)                            AS total_municipios,
    ROUND(SUM(area_km2)::numeric, 0)    AS area_total_km2,
    ROUND(AVG(area_km2)::numeric, 2)    AS area_media_municipio_km2,
    MAX(area_km2)                       AS maior_municipio_km2,
    MIN(area_km2)                       AS menor_municipio_km2,
    SUM(CASE WHEN is_archipelago THEN 1 ELSE 0 END) AS municipios_com_ilhas,
    ROUND(AVG(num_points)::numeric, 0)  AS complexidade_media_contorno,
    ROUND(SUM(populacao)::numeric, 0)   AS populacao_total_uf,
    ROUND(AVG(pib_per_capita)::numeric, 2) AS pib_per_capita_medio_uf
FROM gold.dim_municipio_geo
GROUP BY uf_sigla, uf_nome, regiao_nome
ORDER BY area_total_km2 DESC;
"""

# Query 10: Municípios num raio customizável (parametrizada)
QUERY_MUNICIPIOS_EM_RAIO = """
SELECT
    municipio_nome,
    uf_sigla,
    ROUND(
        ST_Distance(
            centroid::geography,
            ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography
        ) / 1000, 1
    ) AS distancia_km,
    populacao,
    pib_per_capita,
    area_km2
FROM gold.dim_municipio_geo
WHERE ST_DWithin(
    centroid::geography,
    ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography,
    %(raio_metros)s
)
ORDER BY distancia_km;
"""

# ---------------------------------------------------------------------------
# Catálogo de queries
# ---------------------------------------------------------------------------
QUERIES_CATALOG: dict[str, dict] = {
    "municipios_proximos_brasilia": {
        "sql":         QUERY_MUNICIPIOS_PROXIMOS_BRASILIA,
        "params":      None,
        "description": "Municípios em raio de 100km de Brasília, ordenados por distância.",
    },
    "municipio_mais_proximo_capital": {
        "sql":         QUERY_MUNICIPIO_MAIS_PROXIMO_CAPITAL,
        "params":      None,
        "description": "Município mais próximo de cada uma das 10 maiores capitais.",
    },
    "maior_municipio_por_regiao": {
        "sql":         QUERY_MAIOR_MUNICIPIO_POR_REGIAO,
        "params":      None,
        "description": "Município de maior área em cada uma das 5 regiões brasileiras.",
    },
    "municipios_complexos": {
        "sql":         QUERY_MUNICIPIOS_COMPLEXOS,
        "params":      None,
        "description": "Top 20 municípios com geometria complexa (arquipélagos e ilhas).",
    },
    "choropleth_pib": {
        "sql":         QUERY_CHOROPLETH_PIB,
        "params":      None,
        "description": "Dados de choropleth de PIB per capita com coordenadas e GeoJSON.",
    },
    "area_brasil": {
        "sql":         QUERY_AREA_BRASIL,
        "params":      None,
        "description": "Área total do Brasil e estatísticas geométricas.",
    },
    "municipios_fronteira_estadual": {
        "sql":         QUERY_MUNICIPIOS_FRONTEIRA_ESTADUAL,
        "params":      None,
        "description": "Municípios que compartilham fronteira com outro estado (ST_Touches).",
    },
    "uf_geo_summary": {
        "sql":         QUERY_UF_GEO_SUMMARY,
        "params":      None,
        "description": "Resumo geoespacial e demográfico por UF.",
    },
    "municipios_por_uf": {
        "sql":         QUERY_MUNICIPIOS_POR_UF,
        "params":      {"uf_sigla": "SP"},  # padrão: São Paulo
        "description": "Todos os municípios de uma UF específica (default: SP).",
    },
    "municipios_em_raio": {
        "sql":         QUERY_MUNICIPIOS_EM_RAIO,
        "params":      {"lon": -43.1729, "lat": -22.9068, "raio_metros": 50000},  # Rio de Janeiro, 50km
        "description": "Municípios num raio de 50km do Rio de Janeiro (parametrizado).",
    },
}


# ---------------------------------------------------------------------------
# Executor de queries
# ---------------------------------------------------------------------------

def run_query(query_name: str, conn_string: str, extra_params: dict | None = None) -> list[dict]:
    """
    Executa uma query do catálogo e retorna os resultados como lista de dicts.

    Args:
        query_name:   Nome da query (chave do QUERIES_CATALOG)
        conn_string:  String de conexão psycopg2
        extra_params: Parâmetros adicionais/override para queries parametrizadas

    Returns:
        Lista de dicts com os resultados. Retorna [] em caso de erro.
    """
    if query_name not in QUERIES_CATALOG:
        logger.error("Query '%s' não encontrada. Use --list para ver as disponíveis.", query_name)
        return []

    entry = QUERIES_CATALOG[query_name]
    sql = entry["sql"]
    params = dict(entry["params"] or {})
    if extra_params:
        params.update(extra_params)

    logger.info("Executando query: %s", query_name)
    if params:
        logger.info("  Parâmetros: %s", params)

    try:
        with psycopg2.connect(conn_string) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(sql, params or None)
                rows = cur.fetchall()
                return [dict(row) for row in rows]
    except psycopg2.Error as exc:
        logger.error("Erro ao executar query '%s': %s", query_name, exc)
        return []


def _truncate_geojson(row: dict, max_len: int = 80) -> dict:
    """Trunca campos geojson longos para exibição no terminal."""
    result = {}
    for k, v in row.items():
        if k == "geojson" and isinstance(v, str) and len(v) > max_len:
            result[k] = v[:max_len] + "... [truncado]"
        else:
            result[k] = v
    return result


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Executa queries analíticas geoespaciais no lakehouse IBGE."
    )
    parser.add_argument(
        "--query",
        metavar="NOME",
        help="Nome da query a executar (use --list para ver opções).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        default=False,
        help="Lista todas as queries disponíveis.",
    )
    parser.add_argument(
        "--output",
        choices=["pretty", "json", "count"],
        default="pretty",
        help="Formato de saída: pretty (tabela), json (JSON), count (só total).",
    )
    parser.add_argument(
        "--uf",
        metavar="UF",
        default=None,
        help="Filtro de UF para queries parametrizadas (ex: --uf RJ).",
    )
    args = parser.parse_args()

    pg_conn = os.getenv(
        "POSTGRES_CONN",
        "host=postgres port=5432 dbname=ibge_dw user=dw_user password=dw_pass",
    )

    if args.list:
        print("\nQueries disponíveis:")
        print("-" * 60)
        for name, meta in QUERIES_CATALOG.items():
            print(f"  {name:<40} — {meta['description']}")
        print()
        return

    if not args.query:
        parser.print_help()
        return

    extra_params = {}
    if args.uf:
        extra_params["uf_sigla"] = args.uf.upper()

    rows = run_query(args.query, pg_conn, extra_params or None)

    if not rows:
        print("Nenhum resultado.")
        return

    if args.output == "count":
        print(f"Total de linhas: {len(rows)}")
        return

    if args.output == "json":
        # Converte tipos não-serializáveis
        def default_serializer(obj: Any) -> str:
            return str(obj)
        print(json.dumps(rows, ensure_ascii=False, indent=2, default=default_serializer))
        return

    # Pretty print (tabela simples)
    display_rows = [_truncate_geojson(row) for row in rows]
    if display_rows:
        headers = list(display_rows[0].keys())
        col_widths = {h: max(len(h), max(len(str(r.get(h, ""))) for r in display_rows)) for h in headers}
        sep = "-+-".join("-" * col_widths[h] for h in headers)
        header_line = " | ".join(h.ljust(col_widths[h]) for h in headers)
        print(header_line)
        print(sep)
        for row in display_rows:
            print(" | ".join(str(row.get(h, "")).ljust(col_widths[h]) for h in headers))
        print(f"\n{len(rows)} linha(s).")


if __name__ == "__main__":
    main()
