-- Agregações por UF com rankings
{{ config(materialized='table', schema='gold', tags=['gold', 'mart']) }}

SELECT
    m.uf_sigla,
    m.uf_nome,
    m.regiao_nome,
    COUNT(DISTINCT m.municipio_codigo)                      AS total_municipios,
    SUM(f.populacao)                                        AS populacao_total,
    ROUND(AVG(f.pib_per_capita)::numeric, 2)               AS pib_per_capita_medio,
    ROUND(SUM(f.pib_total) / 1e9, 2)                       AS pib_total_bilhoes,
    ROUND(AVG(f.taxa_alfabetizacao)::numeric, 2)           AS taxa_alfabetizacao_media,
    MAX(f.pib_per_capita)                                   AS maior_pib_per_capita_municipio,
    MIN(f.pib_per_capita)                                   AS menor_pib_per_capita_municipio,
    -- Rankings nacionais
    RANK() OVER (ORDER BY AVG(f.pib_per_capita) DESC)      AS rank_nacional_pib,
    RANK() OVER (ORDER BY SUM(f.populacao) DESC)           AS rank_nacional_populacao,
    RANK() OVER (ORDER BY AVG(f.taxa_alfabetizacao) DESC)  AS rank_nacional_alfabetizacao,
    -- Rankings regionais
    RANK() OVER (PARTITION BY m.regiao_sigla ORDER BY AVG(f.pib_per_capita) DESC) AS rank_regional_pib,
    CURRENT_TIMESTAMP AS calculated_at
FROM {{ source('gold', 'fct_indicadores') }} f
INNER JOIN {{ source('gold', 'dim_municipio') }} m ON f.municipio_key = m.municipio_key
GROUP BY m.uf_sigla, m.uf_nome, m.regiao_nome, m.regiao_sigla
ORDER BY pib_per_capita_medio DESC
