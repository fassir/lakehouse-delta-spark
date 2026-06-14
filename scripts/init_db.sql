-- ─────────────────────────────────────────────────────────────────
-- init_db.sql
-- Executed automatically by PostgreSQL on first container startup.
-- Creates the ibge_dw database, users, schemas and grants.
-- ─────────────────────────────────────────────────────────────────

-- ── 1. Create the data-warehouse user ────────────────────────────
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'dw_user') THEN
        CREATE ROLE dw_user LOGIN PASSWORD 'dw_pass';
        RAISE NOTICE 'Role dw_user created.';
    ELSE
        RAISE NOTICE 'Role dw_user already exists, skipping.';
    END IF;
END
$$;

-- ── 2. Create the read-only Grafana role ──────────────────────────
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_reader_pass';
        RAISE NOTICE 'Role grafana_reader created.';
    ELSE
        RAISE NOTICE 'Role grafana_reader already exists, skipping.';
    END IF;
END
$$;

-- ── 3. Create the ibge_dw database ───────────────────────────────
SELECT 'CREATE DATABASE ibge_dw OWNER dw_user'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'ibge_dw')\gexec

-- ─────────────────────────────────────────────────────────────────
-- All subsequent statements run inside ibge_dw
-- ─────────────────────────────────────────────────────────────────
\connect ibge_dw

-- ── 4. Create medallion schemas ───────────────────────────────────
CREATE SCHEMA IF NOT EXISTS bronze AUTHORIZATION dw_user;
CREATE SCHEMA IF NOT EXISTS silver AUTHORIZATION dw_user;
CREATE SCHEMA IF NOT EXISTS gold   AUTHORIZATION dw_user;

-- ── 5. Great Expectations metadata schema ────────────────────────
CREATE SCHEMA IF NOT EXISTS great_expectations AUTHORIZATION dw_user;

-- ── 6. Grant privileges to dw_user ───────────────────────────────
GRANT CONNECT ON DATABASE ibge_dw TO dw_user;
GRANT USAGE, CREATE ON SCHEMA bronze           TO dw_user;
GRANT USAGE, CREATE ON SCHEMA silver           TO dw_user;
GRANT USAGE, CREATE ON SCHEMA gold             TO dw_user;
GRANT USAGE, CREATE ON SCHEMA great_expectations TO dw_user;

ALTER DEFAULT PRIVILEGES FOR ROLE dw_user IN SCHEMA bronze
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO dw_user;
ALTER DEFAULT PRIVILEGES FOR ROLE dw_user IN SCHEMA silver
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO dw_user;
ALTER DEFAULT PRIVILEGES FOR ROLE dw_user IN SCHEMA gold
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO dw_user;
ALTER DEFAULT PRIVILEGES FOR ROLE dw_user IN SCHEMA great_expectations
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO dw_user;

-- ── 7. Grafana read-only access to gold schema ────────────────────
GRANT CONNECT ON DATABASE ibge_dw TO grafana_reader;
GRANT USAGE ON SCHEMA gold TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO grafana_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE dw_user IN SCHEMA gold
    GRANT SELECT ON TABLES TO grafana_reader;

-- ── 8. Seed metadata table for pipeline run tracking ─────────────
SET search_path TO great_expectations;

CREATE TABLE IF NOT EXISTS validation_results (
    id              SERIAL PRIMARY KEY,
    run_id          TEXT        NOT NULL,
    expectation_suite TEXT      NOT NULL,
    dataset         TEXT        NOT NULL,
    success         BOOLEAN     NOT NULL,
    evaluated_expectations INT,
    successful_expectations INT,
    unsuccessful_expectations INT,
    success_percent NUMERIC(5,2),
    run_time        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

GRANT SELECT, INSERT ON great_expectations.validation_results TO dw_user;

-- ── Done ──────────────────────────────────────────────────────────
DO $$ BEGIN RAISE NOTICE '✅ ibge_dw initialised successfully.'; END $$;

-- ============================================================
-- EXTENSÕES GEOESPACIAIS (PostGIS)
-- ============================================================
\c ibge_dw;

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_topology;
CREATE EXTENSION IF NOT EXISTS fuzzystrmatch;      -- para geocoding fuzzy
CREATE EXTENSION IF NOT EXISTS postgis_tiger_geocoder;

-- ============================================================
-- TABELA: bronze.raw_municipio_geometries
-- Armazena o GeoJSON bruto dos polígonos municipais
-- ============================================================
CREATE TABLE IF NOT EXISTS bronze.raw_municipio_geometries (
    id              BIGSERIAL PRIMARY KEY,
    municipio_codigo VARCHAR(7) NOT NULL,           -- código IBGE 7 dígitos
    geojson_raw     JSONB NOT NULL,                 -- resposta bruta da API de malhas
    geometry_type   VARCHAR(50),                    -- 'MultiPolygon' ou 'Polygon'
    num_polygons    INTEGER,                        -- número de polígonos (ilhas)
    num_points      INTEGER,                        -- total de pontos do contorno
    ingested_at     TIMESTAMP DEFAULT NOW(),
    api_source      VARCHAR(200),
    UNIQUE(municipio_codigo)
);

-- ============================================================
-- TABELA: silver.municipio_geometries
-- Dados geográficos limpos e validados com tipos PostGIS nativos
-- ============================================================
CREATE TABLE IF NOT EXISTS silver.municipio_geometries (
    municipio_codigo    VARCHAR(7) PRIMARY KEY,
    municipio_nome      VARCHAR(200),
    uf_sigla            VARCHAR(2),
    regiao_sigla        VARCHAR(2),

    -- Geometria principal (SRID 4326 = WGS84 / SIRGAS 2000 compatível)
    geom                GEOMETRY(MultiPolygon, 4326) NOT NULL,

    -- Centróide calculado (ponto representativo)
    centroid            GEOMETRY(Point, 4326),
    centroid_lon        DECIMAL(12, 8),   -- longitude do centróide
    centroid_lat        DECIMAL(12, 8),   -- latitude do centróide

    -- Métricas geométricas
    area_km2            DECIMAL(14, 4),   -- área em km² (via ST_Area em geografia)
    perimeter_km        DECIMAL(14, 4),   -- perímetro em km
    bbox_west           DECIMAL(12, 8),   -- bounding box oeste
    bbox_east           DECIMAL(12, 8),   -- bounding box leste
    bbox_north          DECIMAL(12, 8),   -- bounding box norte
    bbox_south          DECIMAL(12, 8),   -- bounding box sul
    num_polygons        INTEGER,          -- número de polígonos (ilhas/enclaves)
    num_points          INTEGER,          -- complexidade do contorno

    -- Classificação geométrica
    shape_complexity    VARCHAR(20),      -- 'simples' (<100 pts), 'médio' (100-500), 'complexo' (>500)
    is_archipelago      BOOLEAN,          -- TRUE se num_polygons > 1 (ilhas)

    -- Metadados
    geojson_source      VARCHAR(200),
    processed_at        TIMESTAMP DEFAULT NOW(),
    is_valid            BOOLEAN DEFAULT TRUE,
    validation_error    TEXT              -- mensagem se ST_IsValid = false
);

-- Índice espacial GIST (obrigatório para queries geo rápidas)
CREATE INDEX IF NOT EXISTS idx_silver_geo_geom
    ON silver.municipio_geometries USING GIST (geom);

CREATE INDEX IF NOT EXISTS idx_silver_geo_centroid
    ON silver.municipio_geometries USING GIST (centroid);

CREATE INDEX IF NOT EXISTS idx_silver_geo_uf
    ON silver.municipio_geometries (uf_sigla);

-- ============================================================
-- TABELA: gold.dim_municipio_geo
-- Dimensão geográfica completa para analytics + Grafana
-- ============================================================
CREATE TABLE IF NOT EXISTS gold.dim_municipio_geo (
    municipio_key       VARCHAR(64) PRIMARY KEY,    -- SHA-256 do codigo
    municipio_codigo    VARCHAR(7) NOT NULL,
    municipio_nome      VARCHAR(200),
    uf_sigla            VARCHAR(2),
    uf_nome             VARCHAR(100),
    regiao_nome         VARCHAR(50),
    regiao_sigla        VARCHAR(2),
    porte_municipio     VARCHAR(20),
    nivel_desenvolvimento VARCHAR(20),

    -- Coordenadas do centróide (para mapas de pontos)
    centroid_lon        DECIMAL(12, 8),
    centroid_lat        DECIMAL(12, 8),

    -- Geometria completa (para mapas de polígonos / choropleth)
    geom                GEOMETRY(MultiPolygon, 4326),

    -- GeoJSON serializado (para APIs e Grafana Geomap)
    geojson             TEXT,                       -- ST_AsGeoJSON(geom)

    -- Métricas geográficas
    area_km2            DECIMAL(14, 4),
    perimeter_km        DECIMAL(14, 4),
    is_archipelago      BOOLEAN,
    shape_complexity    VARCHAR(20),
    bbox_west           DECIMAL(12, 8),
    bbox_east           DECIMAL(12, 8),
    bbox_north          DECIMAL(12, 8),
    bbox_south          DECIMAL(12, 8),

    -- Indicadores socioeconômicos (join com fct)
    populacao           BIGINT,
    pib_per_capita      DECIMAL(14, 2),
    taxa_alfabetizacao  DECIMAL(5, 2),
    pib_rank_nacional   INTEGER,

    created_at          TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_geo_geom
    ON gold.dim_municipio_geo USING GIST (geom);
CREATE INDEX IF NOT EXISTS idx_gold_geo_centroid
    ON gold.dim_municipio_geo (centroid_lon, centroid_lat);
CREATE INDEX IF NOT EXISTS idx_gold_geo_uf
    ON gold.dim_municipio_geo (uf_sigla);

-- ============================================================
-- VIEWS ANALÍTICAS GEOESPACIAIS
-- ============================================================

-- View: densidade populacional por município
CREATE OR REPLACE VIEW gold.vw_densidade_populacional AS
SELECT
    g.municipio_codigo,
    g.municipio_nome,
    g.uf_sigla,
    g.regiao_nome,
    g.populacao,
    g.area_km2,
    ROUND((g.populacao / NULLIF(g.area_km2, 0))::numeric, 2) AS densidade_hab_km2,
    CASE
        WHEN (g.populacao / NULLIF(g.area_km2, 0)) > 1000 THEN 'Alta densidade'
        WHEN (g.populacao / NULLIF(g.area_km2, 0)) > 100  THEN 'Média densidade'
        WHEN (g.populacao / NULLIF(g.area_km2, 0)) > 10   THEN 'Baixa densidade'
        ELSE 'Muito baixa'
    END AS categoria_densidade,
    g.pib_per_capita,
    g.geojson,
    g.centroid_lon,
    g.centroid_lat
FROM gold.dim_municipio_geo g
WHERE g.area_km2 > 0 AND g.populacao IS NOT NULL;

-- View: municípios por UF com métricas geográficas agregadas
CREATE OR REPLACE VIEW gold.vw_uf_geo_summary AS
SELECT
    uf_sigla,
    uf_nome,
    regiao_nome,
    COUNT(*)                                AS total_municipios,
    ROUND(SUM(area_km2)::numeric, 2)        AS area_total_km2,
    ROUND(AVG(area_km2)::numeric, 2)        AS area_media_municipio_km2,
    MAX(area_km2)                           AS maior_municipio_km2,
    MIN(area_km2)                           AS menor_municipio_km2,
    SUM(CASE WHEN is_archipelago THEN 1 ELSE 0 END) AS municipios_com_ilhas,
    ROUND(AVG(num_points)::numeric, 0)      AS complexidade_media_contorno
FROM gold.dim_municipio_geo
GROUP BY uf_sigla, uf_nome, regiao_nome;

-- Grants para grafana_reader
GRANT SELECT ON gold.vw_densidade_populacional TO grafana_reader;
GRANT SELECT ON gold.vw_uf_geo_summary TO grafana_reader;
GRANT SELECT ON gold.dim_municipio_geo TO grafana_reader;
GRANT SELECT ON silver.municipio_geometries TO grafana_reader;

-- ── Done (GeoSpatial) ───────────────────────────────────────
DO $$ BEGIN RAISE NOTICE '✅ PostGIS geospatial layer initialised successfully.'; END $$;
