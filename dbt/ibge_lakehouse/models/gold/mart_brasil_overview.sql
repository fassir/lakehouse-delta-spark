-- Visão geral do Brasil: agregações nacionais
{{ config(materialized='table', schema='gold', tags=['gold', 'mart']) }}

SELECT
    COUNT(DISTINCT m.municipio_codigo)                          AS total_municipios,
    SUM(f.populacao)                                            AS populacao_total_brasil,
    ROUND(AVG(f.pib_per_capita)::numeric, 2)                   AS pib_per_capita_medio,
    ROUND(SUM(f.pib_total) / 1e9, 2)                           AS pib_total_bilhoes,
    ROUND(AVG(f.taxa_alfabetizacao)::numeric, 2)               AS taxa_alfabetizacao_media,
    MAX(f.pib_per_capita)                                       AS maior_pib_per_capita,
    MIN(f.pib_per_capita)                                       AS menor_pib_per_capita,
    MAX(f.populacao)                                            AS municipio_mais_populoso,
    MIN(CASE WHEN f.populacao > 0 THEN f.populacao END)        AS municipio_menos_populoso,
    COUNT(CASE WHEN m.porte_municipio = 'Metrópole' THEN 1 END) AS qtd_metropoles,
    COUNT(CASE WHEN m.porte_municipio = 'Grande' THEN 1 END)    AS qtd_grandes,
    COUNT(CASE WHEN m.porte_municipio = 'Médio' THEN 1 END)     AS qtd_medios,
    COUNT(CASE WHEN m.porte_municipio = 'Pequeno' THEN 1 END)   AS qtd_pequenos,
    COUNT(CASE WHEN m.porte_municipio = 'Muito Pequeno' THEN 1 END) AS qtd_muito_pequenos,
    CURRENT_TIMESTAMP                                           AS calculated_at
FROM {{ source('gold', 'fct_indicadores') }} f
INNER JOIN {{ source('gold', 'dim_municipio') }} m ON f.municipio_key = m.municipio_key
