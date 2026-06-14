-- Agregações por Grande Região
{{ config(materialized='table', schema='gold', tags=['gold', 'mart']) }}

SELECT
    m.regiao_nome,
    m.regiao_sigla,
    COUNT(DISTINCT m.municipio_codigo)              AS total_municipios,
    SUM(f.populacao)                                AS populacao_total,
    ROUND(AVG(f.pib_per_capita)::numeric, 2)       AS pib_per_capita_medio,
    ROUND(SUM(f.pib_total) / 1e9, 2)               AS pib_total_bilhoes,
    ROUND(AVG(f.taxa_alfabetizacao)::numeric, 2)   AS taxa_alfabetizacao_media,
    SUM(f.pib_total) / NULLIF(SUM(f.populacao), 0) AS pib_per_capita_ponderado,
    RANK() OVER (ORDER BY AVG(f.pib_per_capita) DESC) AS rank_pib_per_capita,
    RANK() OVER (ORDER BY AVG(f.taxa_alfabetizacao) DESC) AS rank_alfabetizacao,
    CURRENT_TIMESTAMP                               AS calculated_at
FROM {{ source('gold', 'fct_indicadores') }} f
INNER JOIN {{ source('gold', 'dim_municipio') }} m ON f.municipio_key = m.municipio_key
GROUP BY m.regiao_nome, m.regiao_sigla
ORDER BY pib_per_capita_medio DESC
