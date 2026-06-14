# 🏗️ IBGE Lakehouse — Delta Lake + Apache Spark

> **Lakehouse de ponta a ponta** com Apache Spark 3.5, Delta Lake 3.1 e MinIO, ingerindo e transformando dados socioeconômicos do IBGE (PIB, população e alfabetização) de todos os 5.570 municípios brasileiros, com contratos de qualidade Great Expectations e dashboards Grafana.

<p align="center">
  <img src="https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white" alt="Apache Spark 3.5"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-3.1-003366?logo=delta&logoColor=white" alt="Delta Lake 3.1"/>
  <img src="https://img.shields.io/badge/MinIO-S3%20Compatible-C72E49?logo=minio&logoColor=white" alt="MinIO"/>
  <img src="https://img.shields.io/badge/Apache%20Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white" alt="Apache Airflow 2.9"/>
  <img src="https://img.shields.io/badge/Great%20Expectations-0.18-43B02A?logo=greatexpectations&logoColor=white" alt="Great Expectations 0.18"/>
  <img src="https://img.shields.io/badge/dbt-1.8-FF694B?logo=dbt&logoColor=white" alt="dbt 1.8"/>
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white" alt="Python 3.11"/>
  <img src="https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 15"/>
  <img src="https://img.shields.io/badge/Grafana-10-F46800?logo=grafana&logoColor=white" alt="Grafana 10"/>
  <img src="https://img.shields.io/badge/IBGE-Open%20Data-009B3A?logo=data&logoColor=white" alt="IBGE Open Data"/>
  <img src="https://img.shields.io/badge/Docker%20Compose-10%2B%20servi%C3%A7os-2496ED?logo=docker&logoColor=white" alt="Docker Compose"/>
  <img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="MIT License"/>
  <img src="https://img.shields.io/badge/Status-Active-brightgreen" alt="Status: Active"/>
</p>

---

## Índice

- [Visão Geral da Arquitetura](#visão-geral-da-arquitetura)
- [O que torna este projeto diferente](#o-que-torna-este-projeto-diferente)
- [Stack Tecnológico](#stack-tecnológico)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Datasets IBGE](#datasets-ibge)
- [Arquitetura Medallion](#arquitetura-medallion)
- [Delta Lake — Time Travel](#delta-lake--time-travel)
- [Great Expectations — Contratos de Qualidade](#great-expectations--contratos-de-qualidade)
- [DAGs e Orquestração](#dags-e-orquestração)
- [Modelagem Dimensional](#modelagem-dimensional)
- [Quick Start](#quick-start)
- [Comandos Make](#comandos-make)
- [Acessos aos Serviços](#acessos-aos-serviços)
- [Performance e Otimizações](#performance-e-otimizações)
- [Variáveis de Ambiente](#variáveis-de-ambiente)
- [Contribuição](#contribuição)
- [Licença](#licença)

---

## Visão Geral da Arquitetura

O projeto implementa uma arquitetura **Medallion** completa (Bronze → Silver → Gold), utilizando Delta Lake como formato de tabela transacional sobre MinIO (object storage S3-compatible), orquestrado pelo Apache Airflow e servindo dados analíticos via dbt e Grafana.

```
┌─────────────────────────────────────────────────────────────────┐
│                    FONTES DE DADOS — IBGE                       │
│                      (APIs Gratuitas)                           │
│                                                                 │
│  ├── Localidades API    /api/v1/localidades/municipios          │
│  ├── SIDRA PIB          t/5938 → PIB total + PIB per capita     │
│  ├── SIDRA Censo 2022   t/4714 → população residente           │
│  └── Agregados          9543   → taxa de alfabetização          │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           │  PySpark Jobs (SparkSubmitOperator)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│               MinIO — Object Storage S3-Compatible              │
│                                                                 │
│  ├── ibge-bronze/        Delta Lake raw                        │
│  │     ├── localidades/  (particionado por regiao/uf)          │
│  │     ├── pib/          (particionado por ano)                │
│  │     ├── populacao/    (particionado por regiao)             │
│  │     └── alfabetizacao/(particionado por regiao)             │
│  │                                                             │
│  ├── ibge-silver/        Delta Lake enriquecido                │
│  │     ├── municipios_enriched/                                │
│  │     └── indicadores_combinados/                             │
│  │                                                             │
│  ├── ibge-gold/          Delta Lake analítico                  │
│  │     ├── dim_municipio/                                      │
│  │     ├── fct_indicadores/                                    │
│  │     └── mart_*/                                             │
│  │                                                             │
│  └── ibge-checkpoints/   Great Expectations results            │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           │  Sync Gold → PostgreSQL (JDBC)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│               PostgreSQL 15 — ibge_dw                          │
│                                                                 │
│  └── schema gold/                                              │
│        ├── dim_municipio                                        │
│        ├── fct_indicadores                                      │
│        └── marts (sincronizados via Spark JDBC)                 │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           │  dbt models (dbt-core 1.8)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                     dbt Marts Analíticos                        │
│                                                                 │
│  ├── mart_brasil_overview   → KPIs nacionais agregados          │
│  ├── mart_regiao_summary    → comparativo por região            │
│  ├── mart_uf_summary        → ranking e médias por UF           │
│  └── mart_top_municipios    → top N municípios por indicador    │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Grafana 10 — Dashboards                      │
│                                                                 │
│  ├── IBGE Overview          → PIB, população, alfabetização    │
│  └── Delta Lake Health      → métricas de pipeline e qualidade │
└─────────────────────────────────────────────────────────────────┘

       Orquestração: Apache Airflow 2.9 (4 DAGs)
       Qualidade:    Great Expectations 0.18 (3 suites, checkpoints)
       Cluster:      Spark Master + 2 Workers (Docker)
```

---

## O que torna este projeto diferente

Este projeto não é uma demonstração simples de leitura de CSV com Spark. Cada componente foi escolhido para reproduzir fielmente um ambiente de produção de engenharia de dados moderna:

### Delta Lake com ACID e Time Travel
Ao contrário de pipelines baseados em Parquet puro, todas as tabelas são gerenciadas pelo Delta Lake 3.1, que oferece:
- **Transações ACID**: leituras e escritas consistentes, mesmo com falhas parciais
- **Time Travel**: consulta de qualquer versão histórica da tabela por versão ou timestamp
- **Schema Evolution**: adição de colunas sem reprocessamento completo
- **Upserts (MERGE)**: atualização incremental de registros com semântica transacional

### Great Expectations integrado ao Airflow
Os contratos de qualidade não são scripts avulsos — são **checkpoints automatizados** disparados pelos próprios DAGs. Cada camada da arquitetura Medallion possui sua própria suite de expectativas, garantindo que dados inválidos não propaguem para camadas superiores.

### MinIO como S3-Compatible local
O projeto utiliza a API S3 do MinIO identicamente ao Amazon S3. Todos os acessos usam `s3a://` com as mesmas configurações de credenciais e endpoint customizado, tornando a migração para produção na AWS uma questão de alterar variáveis de ambiente — sem nenhuma mudança de código.

### Spark Cluster real via Docker
A stack não simula um ambiente Spark — roda um cluster real com **Spark Master + 2 Workers** em containers separados, com IU de monitoramento, alocação real de executores e paralelismo efetivo.

### Dados reais e de alta fidelidade
Os 5.570 municípios brasileiros são ingeridos de APIs públicas oficiais do IBGE (SIDRA e Localidades), com dados do Censo 2022, PIB municipal e taxa de alfabetização — sem mocks ou datasets sintéticos.

### ZORDER e otimizações analíticas
As tabelas Gold são otimizadas com `ZORDER BY` nas colunas de filtro mais frequentes (ex: `uf`, `regiao`, `porte_municipio`), reduzindo o data skipping e acelerando queries analíticas no Grafana e dbt.

---

## Stack Tecnológico

| Tecnologia            | Versão  | Papel                                                          |
|-----------------------|---------|----------------------------------------------------------------|
| Apache Spark          | 3.5     | Motor de processamento distribuído (ETL, transformações)       |
| Delta Lake            | 3.1     | Formato de tabela transacional sobre object storage            |
| Apache Airflow        | 2.9     | Orquestração de DAGs e agendamento de pipelines                |
| MinIO                 | RELEASE | Object storage S3-compatible para persistência dos dados       |
| PostgreSQL            | 15      | Data warehouse analítico, destino da camada Gold               |
| dbt-core              | 1.8     | Modelagem analítica e marts sobre PostgreSQL                   |
| Great Expectations    | 0.18    | Contratos de qualidade de dados e validação por camada         |
| Grafana               | 10      | Dashboards de negócio e saúde do pipeline                      |
| Python                | 3.11    | Linguagem principal dos jobs PySpark e scripts de orquestração |
| Docker / Compose      | —       | Containerização e orquestração local de todos os serviços      |
| PySpark               | 3.5     | API Python para desenvolvimento dos jobs Spark                 |
| dbt-postgres          | 1.8     | Adapter dbt para PostgreSQL                                    |
| IBGE APIs             | v1/v3   | Fonte de dados pública (Localidades, SIDRA, Agregados)         |

---

## Estrutura do Projeto

```
lakehouse-delta-spark/
│
├── 📁 airflow/                        # Configurações e DAGs do Apache Airflow
│   ├── dags/
│   │   ├── dag_01_ingestion.py        # DAG de ingestão Bronze (IBGE APIs → Delta)
│   │   ├── dag_02_silver.py           # DAG de enriquecimento Silver
│   │   ├── dag_03_gold.py             # DAG analítico Gold + sync PostgreSQL
│   │   └── dag_04_maintenance.py      # DAG de manutenção (VACUUM, OPTIMIZE)
│   ├── plugins/
│   └── logs/
│
├── 📁 spark/                          # Jobs PySpark por camada
│   ├── jobs/
│   │   ├── bronze/
│   │   │   ├── ingest_localidades.py  # Ingestão dos municípios
│   │   │   ├── ingest_pib.py          # Ingestão SIDRA t/5938
│   │   │   ├── ingest_populacao.py    # Ingestão SIDRA t/4714
│   │   │   └── ingest_alfabetizacao.py# Ingestão Agregado 9543
│   │   ├── silver/
│   │   │   ├── transform_municipios.py# Enriquecimento e categorização
│   │   │   └── combine_indicadores.py # Join das 4 fontes
│   │   └── gold/
│   │       ├── build_dim_municipio.py # Dimensão municípios
│   │       ├── build_fct_indicadores.py# Fato indicadores socioeconômicos
│   │       └── sync_postgres.py       # Sincronização Gold → PostgreSQL
│   └── conf/
│       └── spark_defaults.conf        # Configuração do cluster Spark
│
├── 📁 great_expectations/             # Contratos de qualidade de dados
│   ├── expectations/
│   │   ├── bronze_localidades_suite.json
│   │   ├── silver_municipios_suite.json
│   │   └── gold_indicadores_suite.json
│   ├── checkpoints/
│   │   ├── bronze_checkpoint.yml
│   │   ├── silver_checkpoint.yml
│   │   └── gold_checkpoint.yml
│   └── great_expectations.yml
│
├── 📁 dbt/                            # Projeto dbt para marts analíticos
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_dim_municipio.sql
│   │   │   └── stg_fct_indicadores.sql
│   │   └── marts/
│   │       ├── mart_brasil_overview.sql
│   │       ├── mart_regiao_summary.sql
│   │       ├── mart_uf_summary.sql
│   │       └── mart_top_municipios.sql
│   ├── tests/
│   ├── dbt_project.yml
│   └── profiles.yml
│
├── 📁 grafana/                        # Dashboards e provisionamento Grafana
│   ├── dashboards/
│   │   ├── ibge_overview.json         # Dashboard IBGE Overview
│   │   └── delta_health.json          # Dashboard Delta Lake Health
│   └── provisioning/
│       ├── dashboards/
│       └── datasources/
│
├── 📁 infra/                          # Infraestrutura e configurações
│   ├── minio/
│   │   └── init_buckets.sh            # Script de criação dos buckets MinIO
│   └── postgres/
│       └── init_schema.sql            # Schema inicial do data warehouse
│
├── 📁 scripts/                        # Scripts utilitários
│   ├── setup_ge.py                    # Inicialização do Great Expectations
│   ├── run_full_pipeline.sh           # Execução completa do pipeline
│   └── test_connections.py            # Verificação de conectividade
│
├── 📄 docker-compose.yml              # Stack completa (10+ serviços)
├── 📄 Makefile                        # Comandos de conveniência
├── 📄 .env.example                    # Template de variáveis de ambiente
├── 📄 requirements.txt                # Dependências Python
└── 📄 README.md                       # Esta documentação
```

---

## Datasets IBGE

Todos os dados são obtidos das APIs públicas do IBGE, sem autenticação, sem custo e com licença aberta.

| Dataset          | API Endpoint                              | Registros | Atualização | Tabela Bronze                  |
|------------------|-------------------------------------------|-----------|-------------|-------------------------------|
| Localidades      | `/api/v1/localidades/municipios`          | 5.570     | Contínua    | `ibge-bronze/localidades/`    |
| PIB Municipal    | SIDRA `t/5938`                            | ~5.500    | Anual       | `ibge-bronze/pib/`            |
| Censo 2022       | SIDRA `t/4714`                            | 5.570     | Decenal     | `ibge-bronze/populacao/`      |
| Alfabetização    | Agregado `9543`                           | 5.570     | Decenal     | `ibge-bronze/alfabetizacao/`  |

### Detalhes das APIs

**Localidades** — `https://servicodados.ibge.gov.br/api/v1/localidades/municipios`
Retorna todos os municípios com código IBGE, nome, UF e região. Utilizado como tabela de referência para joins.

**SIDRA t/5938** — PIB dos Municípios
Tabela do Sistema IBGE de Recuperação Automática com PIB a preços correntes (R$ mil), valor adicionado bruto por setor e PIB per capita. Granularidade anual, disponível de 2010 em diante.

**SIDRA t/4714** — Censo 2022, População Residente
Dados do Censo Demográfico 2022 com população total, por sexo e situação do domicílio (urbano/rural) para cada município.

**Agregado 9543** — Taxa de Alfabetização
Percentual da população com 15 anos ou mais que sabe ler e escrever, por município, extraído dos resultados do Censo 2022.

---

## Arquitetura Medallion

### 🥉 Camada Bronze — Raw Data

A camada Bronze armazena os dados **exatamente como recebidos das APIs**, sem transformações. Os jobs PySpark salvam os dados no MinIO no formato Delta Lake, particionados para otimizar leituras downstream.

- **Formato**: Delta Lake (Parquet + transaction log)
- **Particionamento**: `regiao`, `uf` (localidades), `ano` (PIB)
- **Schema**: colunas originais da API + metadados de ingestão (`_ingest_timestamp`, `_source_api`)
- **Retenção**: indefinida (time travel ativo)
- **Localização**: `s3a://ibge-bronze/`

### 🥈 Camada Silver — Enriched Data

A camada Silver realiza **limpeza, padronização e enriquecimento** dos dados Bronze:

- Joins entre as 4 fontes pelo código IBGE do município
- Derivação de colunas categóricas: `porte_municipio`, `nivel_desenvolvimento`, `nivel_alfabetizacao`
- Padronização de tipos, tratamento de nulos e remoção de duplicatas
- Validação com Great Expectations antes da escrita
- **Localização**: `s3a://ibge-silver/`

**Colunas derivadas na Silver:**

| Coluna                  | Regra de derivação                                                     |
|-------------------------|------------------------------------------------------------------------|
| `porte_municipio`       | `pequeno` (< 20k hab), `medio` (20k–100k), `grande` (100k–500k), `metrópole` (> 500k) |
| `nivel_desenvolvimento` | Baseado em PIB per capita: `baixo`, `médio`, `alto`, `muito_alto`      |
| `nivel_alfabetizacao`   | `crítico` (< 80%), `baixo` (80–90%), `médio` (90–95%), `alto` (> 95%) |

### 🥇 Camada Gold — Analytical Data

A camada Gold implementa **modelagem dimensional** completa e é sincronizada para o PostgreSQL:

- Tabelas `dim_municipio` e `fct_indicadores` no MinIO (Delta Lake)
- Sincronização via Spark JDBC para o PostgreSQL (`ibge_dw.gold.*`)
- Otimizações `ZORDER` e `OPTIMIZE` aplicadas pelo DAG de manutenção
- Servida para dbt, Grafana e consultas ad hoc
- **Localização**: `s3a://ibge-gold/`

---

## Delta Lake — Time Travel

Uma das funcionalidades mais poderosas do Delta Lake é a capacidade de consultar **versões históricas** das tabelas sem infraestrutura adicional. Cada operação de escrita cria uma nova versão registrada no transaction log.

### Consultar versão específica por número

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TimeTravel") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Ler a versão 0 (carga inicial) da tabela fct_indicadores
df_v0 = spark.read \
    .format("delta") \
    .option("versionAsOf", 0) \
    .load("s3a://ibge-gold/fct_indicadores/")

df_v0.show(5)
```

### Consultar versão por timestamp

```python
# Ler o estado da tabela em uma data específica
df_hist = spark.read \
    .format("delta") \
    .option("timestampAsOf", "2024-01-01 00:00:00") \
    .load("s3a://ibge-gold/fct_indicadores/")

df_hist.printSchema()
```

### Ver histórico completo de operações

```python
# Exibir todas as versões com timestamp, operação e usuário
spark.sql("""
    DESCRIBE HISTORY delta.`s3a://ibge-gold/fct_indicadores/`
""").select("version", "timestamp", "operation", "operationParameters").show(truncate=False)
```

### MERGE incremental (Upsert ACID)

```python
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "s3a://ibge-gold/dim_municipio/")

delta_table.alias("target").merge(
    source=df_updates.alias("source"),
    condition="target.municipio_codigo = source.municipio_codigo"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()
```

### OPTIMIZE e ZORDER (executados pelo DAG de manutenção)

```python
# Compactar arquivos pequenos e otimizar leitura por UF e região
spark.sql("""
    OPTIMIZE delta.`s3a://ibge-gold/fct_indicadores/`
    ZORDER BY (uf, regiao, porte_municipio)
""")

# Limpar versões antigas (reter 7 dias)
spark.sql("""
    VACUUM delta.`s3a://ibge-gold/fct_indicadores/` RETAIN 168 HOURS
""")
```

---

## Great Expectations — Contratos de Qualidade

O projeto utiliza **Great Expectations 0.18** para garantir a qualidade dos dados em cada camada da arquitetura Medallion. As suites são executadas como checkpoints automatizados dentro dos DAGs do Airflow.

### Suites de Expectativas

#### Suite Bronze — `bronze_localidades_suite`

Valida integridade estrutural dos dados brutos ingeridos das APIs:

```python
# Código IBGE deve ter exatamente 6 dígitos numéricos
validator.expect_column_values_to_match_regex(
    column="municipio_codigo",
    regex=r"^\d{6}$"
)

# Nenhum município pode ter código nulo
validator.expect_column_values_to_not_be_null(
    column="municipio_codigo"
)

# Nome do município não pode ser nulo
validator.expect_column_values_to_not_be_null(
    column="municipio_nome"
)

# Deve haver exatamente 5.570 municípios
validator.expect_table_row_count_to_be_between(
    min_value=5560,
    max_value=5580
)

# UF deve ser uma das 27 unidades federativas válidas
validator.expect_column_distinct_values_to_be_in_set(
    column="uf_sigla",
    value_set=[
        "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO",
        "MA", "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR",
        "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO"
    ]
)
```

#### Suite Silver — `silver_municipios_suite`

Valida as transformações e enriquecimentos aplicados na camada Silver:

```python
# Taxa de alfabetização deve estar no intervalo válido [0, 100]
validator.expect_column_values_to_be_between(
    column="taxa_alfabetizacao",
    min_value=0,
    max_value=100
)

# PIB per capita deve ser positivo
validator.expect_column_values_to_be_between(
    column="pib_per_capita",
    min_value=0,
    strictly=True
)

# Porte do município deve ser uma das categorias válidas
validator.expect_column_distinct_values_to_be_in_set(
    column="porte_municipio",
    value_set=["pequeno", "medio", "grande", "metropole"]
)

# Não deve haver duplicatas por código de município
validator.expect_column_values_to_be_unique(
    column="municipio_codigo"
)

# População deve ser inteiro positivo
validator.expect_column_values_to_be_between(
    column="populacao_total",
    min_value=1
)
```

#### Suite Gold — `gold_indicadores_suite`

Valida a consistência e completude dos dados analíticos na camada Gold:

```python
# Integridade referencial: todo município na fct deve existir na dim
validator.expect_column_values_to_not_be_null(
    column="municipio_id"
)

# PIB total não pode ser negativo ou nulo
validator.expect_column_values_to_be_between(
    column="pib_total_rs_mil",
    min_value=0
)

# Nível de desenvolvimento deve ser categorizado
validator.expect_column_distinct_values_to_be_in_set(
    column="nivel_desenvolvimento",
    value_set=["baixo", "medio", "alto", "muito_alto"]
)

# Cobertura mínima: pelo menos 95% dos municípios com dados completos
validator.expect_column_proportion_of_unique_values_to_be_between(
    column="municipio_codigo",
    min_value=0.95
)
```

### Visualização dos Resultados

Os resultados de cada checkpoint são exportados como **Data Docs** (HTML estático) e servidos pelo container `ge-docs` na porta `8181`:

```
http://localhost:8181 → Great Expectations Data Docs
```

Os checkpoints geram relatórios com:
- Percentual de expectativas aprovadas por suite
- Detalhamento das falhas por coluna
- Histórico de execuções anteriores
- Amostras de registros que violaram as expectativas

---

## DAGs e Orquestração

O Apache Airflow 2.9 orquestra 4 DAGs independentes, cada um responsável por uma etapa do pipeline. Todos utilizam o `SparkSubmitOperator` para submeter jobs ao cluster Spark.

### Fluxo entre DAGs

```
dag_01_ingestion    →    dag_02_silver    →    dag_03_gold    →    dag_04_maintenance
   (diária)               (diária)             (diária)             (semanal)
      │                      │                    │                      │
  Bronze raw             Silver enriched       Gold + Postgres        VACUUM +
  (Delta MinIO)          (Delta MinIO)         (Delta + dbt)          OPTIMIZE
      │                      │                    │
  GE Bronze             GE Silver             GE Gold
  Checkpoint            Checkpoint            Checkpoint
```

### Descrição das DAGs

| DAG                    | Schedule    | Responsabilidade                                                                          |
|------------------------|-------------|-------------------------------------------------------------------------------------------|
| `dag_01_ingestion`     | `0 6 * * *` (diária às 6h) | Ingere os 4 datasets IBGE via requests Python, salva Bronze no MinIO como Delta Lake. Executa checkpoint GE Bronze. |
| `dag_02_silver`        | `0 8 * * *` (diária às 8h) | Lê Bronze, aplica limpeza, joins e enriquecimento. Salva Silver. Executa checkpoint GE Silver. Depende de `dag_01`. |
| `dag_03_gold`          | `0 10 * * *`(diária às 10h)| Constrói dim/fct Gold, sincroniza PostgreSQL via JDBC, executa dbt run para marts. Checkpoint GE Gold. Depende de `dag_02`. |
| `dag_04_maintenance`   | `0 2 * * 0` (semanal, dom às 2h) | Executa `OPTIMIZE` + `ZORDER` e `VACUUM` em todas as tabelas Delta. Gera relatório de métricas de saúde das tabelas. |

### Tasks por DAG (exemplo: dag_01_ingestion)

```
dag_01_ingestion
├── check_ibge_api_health       # Verifica disponibilidade das APIs
├── ingest_localidades          # SparkSubmitOperator: ingest_localidades.py
├── ingest_pib                  # SparkSubmitOperator: ingest_pib.py
├── ingest_populacao            # SparkSubmitOperator: ingest_populacao.py
├── ingest_alfabetizacao        # SparkSubmitOperator: ingest_alfabetizacao.py
└── run_bronze_ge_checkpoint    # BashOperator: great_expectations checkpoint run bronze
```

---

## Modelagem Dimensional

### Star Schema — Camada Gold

```
                     ┌──────────────────────┐
                     │   dim_municipio      │
                     │                      │
                     │  municipio_id (PK)   │
                     │  municipio_codigo    │
                     │  municipio_nome      │
                     │  uf_sigla            │
                     │  uf_nome             │
                     │  regiao              │
                     │  latitude            │
                     │  longitude           │
                     │  porte_municipio     │◄──── derivado
                     └──────────┬───────────┘
                                │ 1
                                │
                                │ N
               ┌────────────────▼──────────────────┐
               │         fct_indicadores            │
               │                                   │
               │  indicador_id (PK)                 │
               │  municipio_id (FK)                 │
               │  ano_referencia                    │
               │  populacao_total                   │
               │  populacao_urbana                  │
               │  populacao_rural                   │
               │  pib_total_rs_mil                  │
               │  pib_per_capita                    │
               │  taxa_alfabetizacao                │
               │  nivel_desenvolvimento  ◄──── derivado
               │  nivel_alfabetizacao    ◄──── derivado
               │  _load_timestamp                   │
               └───────────────────────────────────┘
```

### Marts dbt

| Mart                    | Granularidade    | Métricas principais                                                    |
|-------------------------|------------------|------------------------------------------------------------------------|
| `mart_brasil_overview`  | Nacional         | Total de municípios, população total, PIB total, médias nacionais      |
| `mart_regiao_summary`   | Região (5)       | PIB total e per capita, população, taxa de alfabetização por região    |
| `mart_uf_summary`       | UF (27)          | Ranking de UFs por PIB per capita, alfabetização e IDH estimado        |
| `mart_top_municipios`   | Município (top N)| Top 50 municípios por PIB, por alfabetização, por população            |

### Colunas Derivadas — Regras de Negócio

#### `porte_municipio`

| Faixa populacional     | Categoria   |
|------------------------|-------------|
| Até 20.000 habitantes  | `pequeno`   |
| 20.001 – 100.000       | `medio`     |
| 100.001 – 500.000      | `grande`    |
| Acima de 500.000       | `metropole` |

#### `nivel_desenvolvimento`

| PIB per capita (R$)     | Nível           |
|-------------------------|-----------------|
| Até R$ 15.000           | `baixo`         |
| R$ 15.001 – R$ 30.000   | `medio`         |
| R$ 30.001 – R$ 60.000   | `alto`          |
| Acima de R$ 60.000      | `muito_alto`    |

#### `nivel_alfabetizacao`

| Taxa de alfabetização   | Nível      |
|-------------------------|------------|
| Abaixo de 80%           | `critico`  |
| 80% – 90%               | `baixo`    |
| 90% – 95%               | `medio`    |
| Acima de 95%            | `alto`     |

---

## Quick Start

### Pré-requisitos

- Docker Engine 24+ e Docker Compose 2.20+
- Git
- 8 GB de RAM disponíveis para o cluster Spark
- Portas disponíveis: `8080`, `8888`, `9000`, `9001`, `5432`, `3000`, `8181`

### 5 passos para executar o projeto completo

**1. Clone o repositório e configure as variáveis de ambiente**

```bash
git clone https://github.com/fabiopiassi/lakehouse-delta-spark.git
cd lakehouse-delta-spark

cp .env.example .env
# Edite o .env se necessário (valores padrão já funcionam para desenvolvimento local)
```

**2. Suba toda a stack via Docker Compose**

```bash
docker-compose up -d

# Aguarde todos os serviços ficarem healthy (~2-3 minutos)
docker-compose ps
```

**3. Inicialize os buckets MinIO e o schema PostgreSQL**

```bash
make init-infra

# Equivale a:
# docker-compose exec minio-init bash /infra/minio/init_buckets.sh
# docker-compose exec postgres psql -U ibge -d ibge_dw -f /infra/postgres/init_schema.sql
```

**4. Execute o pipeline completo manualmente**

```bash
make run-pipeline

# Ou acesse o Airflow em http://localhost:8080 e ative os DAGs na sequência:
# dag_01_ingestion → dag_02_silver → dag_03_gold
```

**5. Acesse os dashboards**

```bash
# Grafana — dashboards provisionados automaticamente
open http://localhost:3000
# Login: admin / admin123

# Great Expectations Data Docs
open http://localhost:8181

# Spark Master UI
open http://localhost:8888
```

---

## Comandos Make

O `Makefile` centraliza os comandos mais utilizados durante o desenvolvimento e operação:

```bash
# Infraestrutura
make build              # Constrói todas as imagens Docker
make up                 # Sobe toda a stack (docker-compose up -d)
make down               # Para todos os containers
make restart            # Reinicia a stack completa
make logs               # Exibe logs de todos os serviços
make ps                 # Status dos containers

# Inicialização
make init-infra         # Cria buckets MinIO e schema PostgreSQL
make init-ge            # Inicializa projeto Great Expectations
make init-airflow       # Cria usuário admin do Airflow

# Pipeline
make run-pipeline       # Executa o pipeline completo (ingestão → gold)
make run-ingestion      # Executa apenas dag_01 (Bronze)
make run-silver         # Executa apenas dag_02 (Silver)
make run-gold           # Executa apenas dag_03 (Gold + dbt)
make run-maintenance    # Executa dag_04 (VACUUM + OPTIMIZE)

# Qualidade
make ge-bronze          # Executa checkpoint Great Expectations Bronze
make ge-silver          # Executa checkpoint Great Expectations Silver
make ge-gold            # Executa checkpoint Great Expectations Gold
make ge-all             # Executa todos os checkpoints

# dbt
make dbt-run            # Executa todos os models dbt
make dbt-test           # Executa testes dbt
make dbt-docs           # Gera documentação dbt

# Utilitários
make spark-shell        # Abre PySpark REPL no container do Spark Master
make psql               # Abre shell PostgreSQL no ibge_dw
make minio-cli          # Abre MinIO Client (mc) no container
make clean              # Remove volumes Docker (ATENÇÃO: apaga todos os dados)
```

---

## Acessos aos Serviços

| Serviço               | URL                        | Usuário      | Senha        |
|-----------------------|----------------------------|--------------|--------------|
| Apache Airflow        | http://localhost:8080      | `admin`      | `admin`      |
| MinIO Console         | http://localhost:9001      | `minioadmin` | `minioadmin123` |
| MinIO API (S3)        | http://localhost:9000      | `minioadmin` | `minioadmin123` |
| Spark Master UI       | http://localhost:8888      | —            | —            |
| Spark Worker 1 UI     | http://localhost:8081      | —            | —            |
| Spark Worker 2 UI     | http://localhost:8082      | —            | —            |
| Grafana               | http://localhost:3000      | `admin`      | `admin123`   |
| GE Data Docs          | http://localhost:8181      | —            | —            |
| PostgreSQL            | `localhost:5432`           | `ibge`       | `ibge123`    |

> **Nota de segurança**: As credenciais padrão são destinadas exclusivamente ao ambiente de desenvolvimento local. Em produção, substitua todas as senhas por valores seguros via variáveis de ambiente ou gerenciador de segredos.

---

## Performance e Otimizações

### ZORDER — Clustering por colunas de filtro

O Delta Lake implementa uma técnica de **data skipping** baseada em estatísticas de mínimo e máximo por arquivo. O `ZORDER BY` reorganiza os dados para que registros com valores similares nas colunas de filtro fiquem no mesmo conjunto de arquivos, reduzindo dramaticamente a quantidade de dados lidos em queries seletivas.

```sql
-- Otimiza fct_indicadores para filtros por UF, região e porte
OPTIMIZE delta.`s3a://ibge-gold/fct_indicadores/`
ZORDER BY (uf_sigla, regiao, porte_municipio);

-- Otimiza dim_municipio para lookups por código e nome
OPTIMIZE delta.`s3a://ibge-gold/dim_municipio/`
ZORDER BY (municipio_codigo, uf_sigla);
```

### Adaptive Query Execution (AQE)

O Spark 3.5 com AQE habilitado ajusta automaticamente o plano de execução em runtime, baseando-se nas estatísticas reais dos dados:

```python
spark = SparkSession.builder \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .getOrCreate()
```

### Coalesce de Partições

Para evitar geração excessiva de arquivos pequenos ("small files problem") nas tabelas Delta:

```python
# Silver: coalesce para reduzir número de arquivos de saída
df_silver.coalesce(4).write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("regiao") \
    .save("s3a://ibge-silver/municipios_enriched/")
```

### VACUUM — Limpeza de Versões Antigas

```python
# Remove arquivos de versões com mais de 7 dias (168 horas)
spark.sql("""
    VACUUM delta.`s3a://ibge-gold/fct_indicadores/`
    RETAIN 168 HOURS
""")

# Para remover com retenção menor (ambientes de dev), desabilite a verificação
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql("VACUUM delta.`s3a://ibge-gold/fct_indicadores/` RETAIN 0 HOURS")
```

### Configurações de Memória do Cluster

```yaml
# docker-compose.yml — Configuração recomendada para 8GB RAM disponíveis
spark-master:
  environment:
    - SPARK_MASTER_MEMORY=1g

spark-worker-1:
  environment:
    - SPARK_WORKER_MEMORY=2g
    - SPARK_WORKER_CORES=2

spark-worker-2:
  environment:
    - SPARK_WORKER_MEMORY=2g
    - SPARK_WORKER_CORES=2
```

---

## Variáveis de Ambiente

Todas as configurações sensíveis e parametrizáveis são gerenciadas via arquivo `.env`. Copie o `.env.example` e ajuste conforme necessário.

### MinIO / S3

| Variável                  | Padrão            | Descrição                                  |
|---------------------------|-------------------|--------------------------------------------|
| `MINIO_ROOT_USER`         | `minioadmin`      | Usuário root do MinIO                      |
| `MINIO_ROOT_PASSWORD`     | `minioadmin123`   | Senha root do MinIO                        |
| `MINIO_ENDPOINT`          | `http://minio:9000` | Endpoint interno da API S3               |
| `S3A_ACCESS_KEY`          | `minioadmin`      | Access key para o Spark (`s3a://`)         |
| `S3A_SECRET_KEY`          | `minioadmin123`   | Secret key para o Spark                    |
| `BRONZE_BUCKET`           | `ibge-bronze`     | Nome do bucket Bronze                      |
| `SILVER_BUCKET`           | `ibge-silver`     | Nome do bucket Silver                      |
| `GOLD_BUCKET`             | `ibge-gold`       | Nome do bucket Gold                        |
| `GE_BUCKET`               | `ibge-checkpoints`| Nome do bucket Great Expectations          |

### PostgreSQL

| Variável                  | Padrão      | Descrição                               |
|---------------------------|-------------|-----------------------------------------|
| `POSTGRES_HOST`           | `postgres`  | Host do PostgreSQL                      |
| `POSTGRES_PORT`           | `5432`      | Porta do PostgreSQL                     |
| `POSTGRES_DB`             | `ibge_dw`   | Nome do banco de dados                  |
| `POSTGRES_USER`           | `ibge`      | Usuário do PostgreSQL                   |
| `POSTGRES_PASSWORD`       | `ibge123`   | Senha do PostgreSQL                     |

### Apache Airflow

| Variável                    | Padrão                | Descrição                              |
|-----------------------------|-----------------------|----------------------------------------|
| `AIRFLOW_UID`               | `50000`               | UID do processo Airflow                |
| `AIRFLOW__CORE__EXECUTOR`   | `LocalExecutor`       | Executor do Airflow                    |
| `AIRFLOW_ADMIN_USER`        | `admin`               | Usuário admin da UI                    |
| `AIRFLOW_ADMIN_PASSWORD`    | `admin`               | Senha admin da UI                      |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | `changeme`       | Chave secreta da sessão web            |

### Apache Spark

| Variável                     | Padrão     | Descrição                               |
|------------------------------|------------|-----------------------------------------|
| `SPARK_MASTER_URL`           | `spark://spark-master:7077` | URL do Spark Master       |
| `SPARK_DRIVER_MEMORY`        | `1g`       | Memória do Spark driver                 |
| `SPARK_EXECUTOR_MEMORY`      | `1g`       | Memória por executor                    |
| `SPARK_EXECUTOR_CORES`       | `2`        | Número de cores por executor            |

### Grafana

| Variável                     | Padrão     | Descrição                               |
|------------------------------|------------|-----------------------------------------|
| `GF_SECURITY_ADMIN_USER`     | `admin`    | Usuário admin do Grafana                |
| `GF_SECURITY_ADMIN_PASSWORD` | `admin123` | Senha admin do Grafana                  |
| `GF_INSTALL_PLUGINS`         | —          | Plugins adicionais a instalar           |

---

## Contribuição

Contribuições são bem-vindas! Siga os passos abaixo:

1. **Fork** o repositório
2. Crie uma branch para sua feature: `git checkout -b feature/nome-da-feature`
3. Faça commit das suas alterações com mensagens claras: `git commit -m "feat: adiciona nova expectation para tabela silver"`
4. Abra um **Pull Request** descrevendo as mudanças e motivações

### Padrões de commit

Este projeto segue o [Conventional Commits](https://www.conventionalcommits.org/):

```
feat:     nova funcionalidade
fix:      correção de bug
refactor: refatoração de código
docs:     atualização de documentação
test:     adição ou atualização de testes
chore:    manutenção, dependências, configurações
```

### Testes

```bash
# Testes unitários dos jobs PySpark
make test-spark

# Testes dbt
make dbt-test

# Validação de qualidade via Great Expectations
make ge-all
```

---

## Licença

Este projeto está licenciado sob a **Licença MIT** — veja o arquivo [LICENSE](LICENSE) para detalhes.

Os dados utilizados são provenientes das APIs públicas do **IBGE — Instituto Brasileiro de Geografia e Estatística**, disponibilizados sob licença pública e de acesso gratuito em https://www.ibge.gov.br.

---

<p align="center">
  Desenvolvido por <strong>Fabio Piassi</strong> · Engenheiro de Dados Sênior
  <br/>
  Dados: <a href="https://www.ibge.gov.br">IBGE — Instituto Brasileiro de Geografia e Estatística</a> · Licença pública
  <br/><br/>
  <img src="https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white" alt="Spark"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-3.1-003366?logo=delta&logoColor=white" alt="Delta Lake"/>
  <img src="https://img.shields.io/badge/Made%20in-Brasil%20🇧🇷-009C3B" alt="Made in Brasil"/>
</p>
