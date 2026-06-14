# Lakehouse Delta Spark — Architecture

## Overview

End-to-end data engineering pipeline that ingests public IBGE datasets,
stores them in a medallion Delta Lake on MinIO, transforms them with dbt,
validates quality with Great Expectations, and exposes analytics through
Grafana dashboards — all orchestrated by Apache Airflow.

---

## ASCII Architecture Diagram

```
┌────────────────────────────────────────────────────────────────────────────┐
│                            IBGE Public APIs                                │
│                                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  │
│  │  Localidades │  │ PIB Municipal│  │Censo 2022 Pop│  │Alfabetização │  │
│  │ /localidades │  │ SIDRA t/5938 │  │ SIDRA t/4714 │  │ /agregados   │  │
│  │ /municipios  │  │              │  │              │  │ /9543        │  │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  │
└─────────┼─────────────────┼─────────────────┼─────────────────┼──────────┘
          │                 │                 │                 │
          └─────────────────┴────────┬────────┴─────────────────┘
                                     │
                          ┌──────────▼──────────┐
                          │   Apache Airflow 2.9 │
                          │   CeleryExecutor     │
                          │   (orchestration)    │
                          │                      │
                          │  ┌────────────────┐  │
                          │  │ Redis (broker) │  │
                          │  └────────────────┘  │
                          └──────────┬───────────┘
                                     │
              ┌──────────────────────┼──────────────────────┐
              │                      │                      │
              ▼                      ▼                      ▼
   ┌────────────────────┐  ┌──────────────────┐  ┌──────────────────────┐
   │  Apache Spark 3.5  │  │  MinIO (S3)      │  │    PostgreSQL 15      │
   │  + Delta Lake 3.1  │  │                  │  │                      │
   │                    │  │  ┌────────────┐  │  │  ┌────────────────┐  │
   │  spark-master      │  │  │ibge-bronze │  │  │  │  airflow (db)  │  │
   │  spark-worker ×2   │  │  ├────────────┤  │  │  ├────────────────┤  │
   │                    │  │  │ibge-silver │  │  │  │    ibge_dw     │  │
   │  Delta Tables:     │  │  ├────────────┤  │  │  │  ┌──────────┐ │  │
   │  • bronze.*        │◄─┼─►│ibge-gold   │  │  │  │  │ bronze   │ │  │
   │  • silver.*        │  │  ├────────────┤  │  │  │  ├──────────┤ │  │
   │  • gold.*          │  │  │ibge-checks │  │  │  │  │ silver   │ │  │
   └────────────────────┘  │  └────────────┘  │  │  ├──────────┤ │  │
                           └──────────────────┘  │  │  │  gold    │ │  │
                                     ▲           │  │  ├──────────┤ │  │
                                     │           │  │  │   ge_*   │ │  │
              ┌──────────────────────┘           │  │  └──────────┘ │  │
              │                                  │  └────────────────┘  │
   ┌──────────┴───────────┐                      └──────────────────────┘
   │  Great Expectations  │                                  ▲
   │       0.18           │                                  │
   │                      │                       ┌──────────┴───────────┐
   │  expectations store ─┼─► MinIO               │      dbt-postgres     │
   │  validations store  ─┼─► MinIO               │   ibge_lakehouse     │
   │  checkpoints store  ─┼─► MinIO               │                      │
   │  data docs          ─┼─► MinIO               │  bronze/ models      │
   └──────────────────────┘   + local             │  silver/ models      │
                                                  │  gold/  models       │
                                                  └──────────────────────┘
                                                              │
                                                              ▼
                                                  ┌──────────────────────┐
                                                  │    Grafana 10.4      │
                                                  │                      │
                                                  │  PostgreSQL DS       │
                                                  │  → gold schema       │
                                                  │                      │
                                                  │  Dashboards:         │
                                                  │  • PIB por UF        │
                                                  │  • Pop. Residente    │
                                                  │  • Alfabetização     │
                                                  │  • Rank Municípios   │
                                                  └──────────────────────┘
```

---

## Data Flow

```
IBGE API
   │
   │  HTTP GET (JSON)
   ▼
[Airflow DAG] ──► Python Operator ──► raw JSON to MinIO (ibge-bronze)
                                              │
                                              │  Spark read JSON
                                              ▼
                                    [Spark Job] ──► Delta Table (bronze.*)
                                              │
                                              │  Great Expectations
                                              │  bronze checkpoint
                                              ▼
                                    [Spark Job] ──► Delta Table (silver.*)
                                    (type casting, dedup, null handling)
                                              │
                                              │  GE silver checkpoint
                                              ▼
                                    [dbt run] ──► PostgreSQL gold schema
                                    (business aggregates, KPIs)
                                              │
                                              ▼
                                    [Grafana] ──► Dashboards
```

---

## Medallion Architecture

| Layer  | Storage         | Format       | Description                                  |
|--------|-----------------|--------------|----------------------------------------------|
| Bronze | MinIO           | Delta / JSON | Raw data as received from APIs               |
| Silver | MinIO           | Delta        | Cleaned, typed, deduplicated                 |
| Gold   | PostgreSQL      | Tables       | Aggregates and KPIs ready for analytics      |

---

## Services & Ports

| Service           | Image                     | Port(s)        | Purpose                          |
|-------------------|---------------------------|----------------|----------------------------------|
| postgres          | postgis/postgis:15-3.4    | 5432           | Airflow metastore + ibge_dw      |
| redis             | redis:7.2-alpine          | 6379           | Celery message broker            |
| minio             | minio/minio:latest        | 9000, 9001     | S3-compatible object storage     |
| minio-init        | minio/mc:latest           | —              | One-shot bucket creation         |
| spark-master      | bitnami/spark:3.5         | 8888, 7077     | Spark cluster master             |
| spark-worker ×2   | bitnami/spark:3.5         | 8081           | Spark workers (2 replicas)       |
| airflow-webserver | apache/airflow:2.9.3      | 8080           | DAG management UI                |
| airflow-scheduler | apache/airflow:2.9.3      | —              | DAG scheduling                   |
| airflow-worker    | apache/airflow:2.9.3      | —              | Celery task execution            |
| airflow-triggerer | apache/airflow:2.9.3      | —              | Deferred task triggering         |
| grafana           | grafana/grafana:10.4.0    | 3000           | Analytics dashboards             |

---

## IBGE Datasets

| Dataset         | API Endpoint                                                                     | Variables           |
|-----------------|---------------------------------------------------------------------------------|---------------------|
| Localidades     | `https://servicodados.ibge.gov.br/api/v1/localidades/municipios`                | municipio, UF, região, coords |
| PIB Municipal   | `https://apisidra.ibge.gov.br/values/t/5938/n6/all/v/37,543/p/last`            | PIB total, PIB per capita     |
| Censo 2022 Pop  | `https://apisidra.ibge.gov.br/values/t/4714/n6/all/v/93/p/last`                | população residente           |
| Alfabetização   | `https://servicodados.ibge.gov.br/api/v3/agregados/9543/periodos/2022/variaveis/1648?localidades=N6[all]` | taxa de alfabetização |

---

## Getting Started

```bash
# 1. Copy and configure environment
cp .env.example .env
# Edit .env — generate Fernet key:
# python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# 2. Start all services
make up

# 3. Wait ~2 minutes for Airflow to initialise, then verify
make ps

# 4. Create MinIO buckets (if minio-init container failed)
make init-buckets

# 5. Install dbt packages
make dbt-deps

# 6. Run dbt models
make dbt-run

# 7. Access UIs
make airflow-ui   # http://localhost:8080  (admin / admin123)
make minio-ui     # http://localhost:9001  (minioadmin / minioadmin123)
make grafana-ui   # http://localhost:3000  (admin / admin123)
make spark-ui     # http://localhost:8888
```

---

## Network

All services communicate over the `lakehouse-net` bridge network.
External access is only through mapped host ports.

```
lakehouse-net (bridge)
├── postgres        (postgres:5432)
├── redis           (redis:6379)
├── minio           (minio:9000, minio:9001)
├── spark-master    (spark-master:7077, spark-master:8888)
├── spark-worker-*  (spark-worker-*:8081)
├── airflow-*       (airflow-webserver:8080)
└── grafana         (grafana:3000)
```
