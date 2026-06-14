-- Top/Bottom municípios por PIB per capita, por região
{{ config(materialized='table', schema='gold', tags=['gold', 'mart']) }}

WITH ranked AS (
    SELECT
        m.municipio_nome,
        m.municipio_codigo,
        m.uf_sigla,
        m.regiao_nome,
        m.porte_municipio,
        m.nivel_desenvolvimento,
        m.nivel_alfabetizacao,
        f.pib_per_capita,
        f.pib_total,
        f.populacao,
        f.taxa_alfabetizacao,
        RANK() OVER (ORDER BY f.pib_per_capita DESC)                             AS rank_pib_nacional,
        RANK() OVER (PARTITION BY m.regiao_sigla ORDER BY f.pib_per_capita DESC) AS rank_pib_regional,
        RANK() OVER (PARTITION BY m.uf_sigla ORDER BY f.pib_per_capita DESC)     AS rank_pib_uf,
        RANK() OVER (ORDER BY f.populacao DESC)                                  AS rank_populacao
    FROM {{ source('gold', 'fct_indicadores') }} f
    INNER JOIN {{ source('gold', 'dim_municipio') }} m ON f.municipio_key = m.municipio_key
)
SELECT * FROM ranked
WHERE rank_pib_nacional <= 50 OR rank_pib_nacional >= (SELECT COUNT(*) - 50 FROM ranked)
ORDER BY rank_pib_nacional
