-- Mart analítico geoespacial — une indicadores socioeconômicos com métricas geográficas
-- Tabela destino: gold.mart_geo_analytics
-- Dependência upstream: gold.dim_municipio_geo (populada por ibge_geo_dag)
--
-- Uso no Grafana:
--   - Geomap panel: SELECT centroid_lon, centroid_lat, municipio_nome, pib_per_capita
--   - Choropleth: SELECT geojson, pib_per_capita, quintil_pib_nacional
--   - Tabela de densidade: SELECT municipio_nome, uf_sigla, densidade_demografica
--
{{ config(
    materialized='table',
    schema='gold',
    tags=['gold', 'mart', 'geo', 'analytics'],
    post_hook=[
        "CREATE INDEX IF NOT EXISTS idx_mart_geo_uf ON {{ this }} (uf_sigla)",
        "CREATE INDEX IF NOT EXISTS idx_mart_geo_regiao ON {{ this }} (regiao_sigla)",
        "CREATE INDEX IF NOT EXISTS idx_mart_geo_coords ON {{ this }} (centroid_lon, centroid_lat)",
        "GRANT SELECT ON {{ this }} TO grafana_reader"
    ]
) }}

SELECT
    g.municipio_codigo,
    g.municipio_nome,
    g.uf_sigla,
    g.uf_nome,
    g.regiao_nome,
    g.regiao_sigla,
    g.porte_municipio,
    g.nivel_desenvolvimento,

    -- Coordenadas (centróide) para Grafana Geomap
    g.centroid_lon,
    g.centroid_lat,

    -- GeoJSON para Grafana Geomap panel (choropleth de polígonos)
    -- Serializado com 6 casas decimais = precisão ~11cm (suficiente para cartografia municipal)
    g.geojson,

    -- Métricas geográficas
    g.area_km2,
    g.perimeter_km,
    g.num_polygons,
    g.is_archipelago,
    g.shape_complexity,
    g.bbox_west,
    g.bbox_east,
    g.bbox_north,
    g.bbox_south,

    -- Indicadores socioeconômicos
    g.populacao,
    g.pib_per_capita,
    g.taxa_alfabetizacao,
    g.pib_rank_nacional,

    -- Métricas derivadas (geo + socioeconômico)
    ROUND(
        (g.populacao::decimal / NULLIF(g.area_km2, 0)),
        2
    )                                                          AS densidade_demografica,

    ROUND(
        (g.pib_per_capita * g.populacao / 1e9),
        4
    )                                                          AS pib_total_bilhoes,

    -- Índice de compacidade de Polsby-Popper
    -- Varia 0 (mais irregular) a 1 (círculo perfeito)
    -- Útil para identificar municípios com fronteiras muito recortadas
    ROUND(
        CASE
            WHEN g.perimeter_km > 0
            THEN (4 * 3.14159265358979 * g.area_km2) / NULLIF(g.perimeter_km * g.perimeter_km, 0)
            ELSE NULL
        END::numeric,
        4
    )                                                          AS compacidade_polsby_popper,

    -- Quintis nacionais (para choropleth maps — cores por faixa de valor)
    NTILE(5) OVER (
        ORDER BY g.pib_per_capita
    )                                                          AS quintil_pib_nacional,

    NTILE(5) OVER (
        ORDER BY g.populacao::decimal / NULLIF(g.area_km2, 0)
    )                                                          AS quintil_densidade,

    NTILE(5) OVER (
        ORDER BY g.taxa_alfabetizacao
    )                                                          AS quintil_alfabetizacao,

    NTILE(5) OVER (
        ORDER BY g.area_km2
    )                                                          AS quintil_area,

    -- Quintis regionais (comparação dentro da mesma região)
    NTILE(5) OVER (
        PARTITION BY g.regiao_sigla
        ORDER BY g.pib_per_capita
    )                                                          AS quintil_pib_regional,

    NTILE(5) OVER (
        PARTITION BY g.uf_sigla
        ORDER BY g.populacao
    )                                                          AS quintil_populacao_uf,

    -- Ranking nacional de área (1 = maior município)
    RANK() OVER (
        ORDER BY g.area_km2 DESC
    )                                                          AS rank_area_nacional,

    -- Classificação integrada de desenvolvimento socioeconômico
    CASE
        WHEN g.pib_per_capita > 50000 AND g.taxa_alfabetizacao > 95 THEN 'Desenvolvido'
        WHEN g.pib_per_capita > 25000 AND g.taxa_alfabetizacao > 85 THEN 'Em desenvolvimento'
        WHEN g.pib_per_capita > 10000 OR g.taxa_alfabetizacao > 75  THEN 'Intermediário'
        ELSE 'Vulnerável'
    END                                                        AS classificacao_ied,

    -- Classificação de densidade demográfica
    CASE
        WHEN (g.populacao::decimal / NULLIF(g.area_km2, 0)) > 1000 THEN 'Muito alta (>1000 hab/km²)'
        WHEN (g.populacao::decimal / NULLIF(g.area_km2, 0)) > 100  THEN 'Alta (100-1000 hab/km²)'
        WHEN (g.populacao::decimal / NULLIF(g.area_km2, 0)) > 10   THEN 'Média (10-100 hab/km²)'
        WHEN (g.populacao::decimal / NULLIF(g.area_km2, 0)) > 1    THEN 'Baixa (1-10 hab/km²)'
        ELSE 'Muito baixa (<1 hab/km²)'
    END                                                        AS categoria_densidade,

    -- Classificação de tamanho geográfico
    CASE
        WHEN g.area_km2 > 10000  THEN 'Muito grande (>10.000 km²)'
        WHEN g.area_km2 > 1000   THEN 'Grande (1.000-10.000 km²)'
        WHEN g.area_km2 > 100    THEN 'Médio (100-1.000 km²)'
        WHEN g.area_km2 > 10     THEN 'Pequeno (10-100 km²)'
        ELSE 'Muito pequeno (<10 km²)'
    END                                                        AS categoria_area,

    g.created_at

FROM gold.dim_municipio_geo g
WHERE g.centroid_lon IS NOT NULL
  AND g.centroid_lat IS NOT NULL
  -- Coordenadas dentro dos limites do território brasileiro
  AND g.centroid_lon BETWEEN -74.0 AND -28.0
  AND g.centroid_lat BETWEEN -34.0 AND  6.0
