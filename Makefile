.DEFAULT_GOAL := help
-include .env
export

VENV      ?= .venv
PYTHON    := $(abspath $(VENV)/bin/python)
PIP       := $(abspath $(VENV)/bin/pip)
RUFF      := $(abspath $(VENV)/bin/ruff)
PYTEST    := $(abspath $(VENV)/bin/pytest)

# Parâmetros opcionais para trigger das DAGs
TENANT    ?= all
RETENTION ?= 30
KEEP_LAST ?= 10
DRY_RUN   ?= true

# Testes e dbt (o Jenkinsfile passa PYTEST_ARGS com --junitxml)
PYTEST_ARGS ?= -v
DBT_VENV    ?= .dbt-venv
DBT_PINS    := dbt-core==1.12.8 dbt-postgres==1.11.0

.PHONY: help env venv build up down restart ps logs reset db-shell db-migrate \
	    seed dags-sync dag-ingest dag-prune \
	    lint lint-fix test-api test-airflow test test-e2e ci dbt-parse jenkins-up

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-16s\033[0m %s\n", $$1, $$2}'

env: ## Gera o .env local a partir do .env.example com o UID da WSL
	@if [ ! -f .env ]; then \
	  secret=$$(openssl rand -hex 32) && [ -n "$$secret" ] || { echo "falha ao gerar AIRFLOW_JWT_SECRET (openssl)" >&2; exit 1; }; \
	  dbt_pw=$$(openssl rand -hex 24) && bi_pw=$$(openssl rand -hex 24) && pga_pw=$$(openssl rand -hex 24) && \
	    jk_pw=$$(openssl rand -hex 24) && \
	    [ -n "$$dbt_pw" ] && [ -n "$$bi_pw" ] && [ -n "$$pga_pw" ] && [ -n "$$jk_pw" ] || { echo "falha ao gerar senhas (openssl)" >&2; exit 1; }; \
	  docker_gid=$$(stat -c %g /var/run/docker.sock 2>/dev/null || echo 999); \
	  cp .env.example .env && \
	  sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env && \
	  sed -i "s/^AIRFLOW_JWT_SECRET=.*/AIRFLOW_JWT_SECRET=$$secret/" .env && \
	  sed -i "s/^VTX_DBT_PASSWORD=.*/VTX_DBT_PASSWORD=$$dbt_pw/" .env && \
	  sed -i "s/^VTX_BI_PASSWORD=.*/VTX_BI_PASSWORD=$$bi_pw/" .env && \
	  sed -i "s/^PGADMIN_DEFAULT_PASSWORD=.*/PGADMIN_DEFAULT_PASSWORD=$$pga_pw/" .env && \
	  sed -i "s/^JENKINS_ADMIN_PASSWORD=.*/JENKINS_ADMIN_PASSWORD=$$jk_pw/" .env && \
	  sed -i "s/^DOCKER_GID=.*/DOCKER_GID=$$docker_gid/" .env && \
	  echo ".env criado com AIRFLOW_UID=$$(id -u)"; \
	else \
	  echo ".env já existe (nenhuma alteração feita)."; \
	fi

venv: ## Cria .venv local e instala dependências de lint e testes
	@if [ ! -d "$(VENV)" ]; then python3 -m venv "$(VENV)"; fi
	$(PIP) install -q -e "./api[dev]" pymupdf==1.25.3

build: env ## Constrói as imagens locais (Airflow, MinIO e API) sem race condition
	docker compose build airflow-init minio api

up: env ## Sobe toda a stack Docker em background
	mkdir -p airflow/logs
	docker compose up -d

down: ## Para e remove os containers mantendo os volumes
	docker compose down

restart: down up ## Reinicia todos os serviços

ps: ## Exibe o status dos containers
	docker compose ps -a

logs: ## Acompanha os logs em tempo real (ex: make logs s=api)
	docker compose logs -f $(s)

reset: ## Remove containers e volumes de dados (zera banco e MinIO)
	docker compose down -v

db-shell: ## Abre o console psql dentro do container do PostgreSQL
	docker compose exec postgres psql -U $${POSTGRES_USER} -d $${POSTGRES_DB}

db-migrate: ## Aplica as migrações idempotentes de infra/postgres/migrations (stack no ar)
	docker compose exec -T -e VTX_DBT_PASSWORD -e VTX_BI_PASSWORD postgres sh /docker-entrypoint-initdb.d/04-apply-migrations.sh

seed: ## Envia os documentos de amostra (PDF + Markdown) ao bucket MinIO
	docker compose exec -T airflow-scheduler python - < scripts/seed_minio_samples.py

dags-sync: ## Resserializa DAGs no Airflow e verifica erros de importação
	docker compose exec airflow-scheduler airflow dags reserialize
	docker compose exec airflow-scheduler airflow dags list-import-errors
	docker compose exec airflow-scheduler airflow dags list

dag-ingest: ## Dispara a DAG de ingestão (ex: make dag-ingest TENANT=tenant_alpha)
	docker compose exec airflow-scheduler airflow dags unpause rag_document_ingestion
	docker compose exec airflow-scheduler airflow dags trigger rag_document_ingestion \
	  --conf '{"tenant_id": "$(TENANT)"}'

dag-prune: ## Dispara a DAG de pruning de checkpoints (ex: make dag-prune KEEP_LAST=5 DRY_RUN=false)
	docker compose exec airflow-scheduler airflow dags unpause rag_agent_memory_pruning
	docker compose exec airflow-scheduler airflow dags trigger rag_agent_memory_pruning \
	  --conf '{"retention_days": $(RETENTION), "keep_last_n": $(KEEP_LAST), "dry_run": $(DRY_RUN), "run_vacuum": true}'

lint: ## Executa Ruff em toda a base Python (mesma regra do CI)
	$(RUFF) check --config api/pyproject.toml api airflow/plugins airflow/dags airflow/tests scripts

lint-fix: ## Aplica correções automáticas do Ruff
	$(RUFF) check --fix --config api/pyproject.toml api airflow/plugins airflow/dags airflow/tests scripts

test-api: ## Executa a suíte Pytest da API FastAPI + LangGraph
	cd api && $(PYTEST) $(PYTEST_ARGS)

test-airflow: ## Executa a suíte Pytest do pipeline Airflow (ingestão e pruning)
	PYTHONPATH=airflow/plugins $(PYTEST) $(PYTEST_ARGS) airflow/tests

test: test-api test-airflow ## Executa todas as suítes de testes unitários

test-e2e: ## Valida a stack no ar com 9 checagens (health, seed, dedup, RLS, SSE, restart, pruning, curadoria, metricas por tenant); exige OPENAI_API_KEY real
	$(PYTHON) scripts/test_e2e_stack.py

dbt-parse: ## Valida o projeto dbt sem banco (mesmos pins do CI e da imagem do Airflow)
	@if [ ! -d "$(DBT_VENV)" ]; then python3 -m venv "$(DBT_VENV)"; fi
	$(DBT_VENV)/bin/pip install -q $(DBT_PINS)
	RAG_DB_NAME=$${RAG_DB_NAME:-ci} VTX_DBT_PASSWORD=$${VTX_DBT_PASSWORD:-ci} \
	  $(DBT_VENV)/bin/dbt parse --project-dir airflow/dbt/rag_metrics --profiles-dir airflow/dbt/rag_metrics

jenkins-up: env ## Sobe o Jenkins local (profile ci) com o job vtx-rag-ci configurado como código
	docker compose --profile ci up -d --build jenkins

ci: lint test ## Simula o pipeline completo do GitHub Actions localmente
