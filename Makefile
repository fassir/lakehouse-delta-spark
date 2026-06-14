# ─────────────────────────────────────────────────────────────────
# Makefile — lakehouse-delta-spark helper targets
# ─────────────────────────────────────────────────────────────────
SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE    := docker compose
PROJECT    := lakehouse-delta-spark
AIRFLOW_UI := http://localhost:8080
MINIO_UI   := http://localhost:9001
GRAFANA_UI := http://localhost:3000
SPARK_UI   := http://localhost:8888
DBT_DIR    := dbt/ibge_lakehouse

.PHONY: help up down restart logs ps \
        init-buckets spark-shell \
        airflow-ui minio-ui grafana-ui spark-ui \
        dbt-deps dbt-run dbt-test dbt-docs \
        ge-validate ge-docs \
        clean

# ── help ──────────────────────────────────────────────────────────
help: ## Show this help message
	@echo ""
	@echo "  lakehouse-delta-spark — available targets"
	@echo "  ─────────────────────────────────────────"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'
	@echo ""

# ── Docker Compose lifecycle ──────────────────────────────────────
up: ## Start all services (detached)
	$(COMPOSE) --project-name $(PROJECT) up -d --build
	@echo ""
	@echo "  Services started. UI endpoints:"
	@echo "    Airflow   → $(AIRFLOW_UI)   (admin / admin123)"
	@echo "    MinIO     → $(MINIO_UI)   (minioadmin / minioadmin123)"
	@echo "    Grafana   → $(GRAFANA_UI)      (admin / admin123)"
	@echo "    Spark UI  → $(SPARK_UI)"
	@echo ""

down: ## Stop and remove containers (preserves volumes)
	$(COMPOSE) --project-name $(PROJECT) down

restart: ## Restart all services
	$(MAKE) down
	$(MAKE) up

logs: ## Tail logs for all services (Ctrl-C to exit)
	$(COMPOSE) --project-name $(PROJECT) logs -f

ps: ## Show running containers and their status
	$(COMPOSE) --project-name $(PROJECT) ps

# ── Initialisation ────────────────────────────────────────────────
init-buckets: ## Create MinIO buckets (run after services are up)
	@echo "Creating MinIO buckets..."
	MINIO_ENDPOINT=http://localhost:9000 \
	MINIO_ROOT_USER=minioadmin \
	MINIO_ROOT_PASSWORD=minioadmin123 \
	python scripts/create_minio_buckets.py

# ── Spark ─────────────────────────────────────────────────────────
spark-shell: ## Open an interactive PySpark shell inside spark-master
	$(COMPOSE) --project-name $(PROJECT) exec spark-master \
		/opt/bitnami/spark/bin/pyspark \
		--master spark://spark-master:7077 \
		--packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
		--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
		--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog

# ── Browser shortcuts ────────────────────────────────────────────
airflow-ui: ## Open Airflow UI in the default browser
	@open $(AIRFLOW_UI) 2>/dev/null || xdg-open $(AIRFLOW_UI) 2>/dev/null || echo "Navigate to $(AIRFLOW_UI)"

minio-ui: ## Open MinIO Console in the default browser
	@open $(MINIO_UI) 2>/dev/null || xdg-open $(MINIO_UI) 2>/dev/null || echo "Navigate to $(MINIO_UI)"

grafana-ui: ## Open Grafana in the default browser
	@open $(GRAFANA_UI) 2>/dev/null || xdg-open $(GRAFANA_UI) 2>/dev/null || echo "Navigate to $(GRAFANA_UI)"

spark-ui: ## Open Spark Master UI in the default browser
	@open $(SPARK_UI) 2>/dev/null || xdg-open $(SPARK_UI) 2>/dev/null || echo "Navigate to $(SPARK_UI)"

# ── dbt ───────────────────────────────────────────────────────────
dbt-deps: ## Install dbt packages
	cd $(DBT_DIR) && dbt deps

dbt-run: ## Run all dbt models
	cd $(DBT_DIR) && dbt run --profiles-dir .

dbt-test: ## Run dbt tests
	cd $(DBT_DIR) && dbt test --profiles-dir .

dbt-docs: ## Generate and serve dbt docs (opens at http://localhost:8000)
	cd $(DBT_DIR) && dbt docs generate --profiles-dir . && dbt docs serve

# ── Great Expectations ────────────────────────────────────────────
ge-validate: ## Run all GE checkpoints
	cd great_expectations && \
	great_expectations checkpoint run ibge_bronze_checkpoint && \
	great_expectations checkpoint run ibge_silver_checkpoint

ge-docs: ## Build and open GE Data Docs
	cd great_expectations && great_expectations docs build

# ── Cleanup ───────────────────────────────────────────────────────
clean: ## Remove containers, volumes and cached images (DESTRUCTIVE)
	@echo "⚠️  This will delete all data volumes. Press Ctrl-C to abort."
	@sleep 5
	$(COMPOSE) --project-name $(PROJECT) down -v --remove-orphans --rmi local
