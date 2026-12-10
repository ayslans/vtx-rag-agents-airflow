.DEFAULT_GOAL := help
-include .env
export

.PHONY: help env up down restart ps logs reset db-shell api-lint api-test

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-16s\033[0m %s\n", $$1, $$2}'

env: ## Gera o .env local a partir do .env.example com o UID da WSL
	@if [ ! -f .env ]; then \
	  cp .env.example .env && \
	  sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$$(id -u)/" .env && \
	  echo ".env criado com AIRFLOW_UID=$$(id -u)"; \
	else \
	  echo ".env já existe (nenhuma alteração feita)."; \
	fi

up: env ## Sobe toda a stack Docker em background
	docker compose up -d

down: ## Para e remove os containers mantendo os volumes
	docker compose down

restart: down up ## Reinicia todos os serviços

ps: ## Exibe o status dos containers
	docker compose ps

logs: ## Acompanha os logs em tempo real (ex: make logs s=postgres)
	docker compose logs -f $(s)

reset: ## Remove containers e volumes de dados (zera banco e MinIO)
	docker compose down -v

db-shell: ## Abre o console psql dentro do container do PostgreSQL
	docker compose exec postgres psql -U $${POSTGRES_USER} -d $${POSTGRES_DB}

api-lint: ## Executa lint na API com Ruff
	cd api && ruff check src tests

api-test: ## Executa testes unitários da API com Pytest
	cd api && pytest -v
