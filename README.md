<div align="center">

# vtx-rag-agents-airflow

**Arquitetura de referência para RAG multi-tenant com Apache Airflow, FastAPI, LangGraph e pgvector.**

[![CI main](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?branch=main&event=push&label=CI%20main&logo=githubactions&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=branch%3Amain)
[![Checks de PR](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?event=pull_request&label=Checks%20de%20PR&logo=github&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=event%3Apull_request)
![Licença](https://img.shields.io/badge/Licen%C3%A7a-MIT-green.svg)

**API e agente**<br/>
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20SSE-009688?logo=fastapi&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?logo=pydantic&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-AsyncPostgresSaver-1C3C3C?logo=langchain&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-Embeddings%20%2B%20LLM-412991?logo=openai&logoColor=white)

**Pipeline e métricas**<br/>
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Astronomer Cosmos](https://img.shields.io/badge/Astronomer%20Cosmos-1.16.0-6B4FBB)
![dbt](https://img.shields.io/badge/dbt--core-1.12.8-FF694B?logo=dbt&logoColor=white)
![PyMuPDF](https://img.shields.io/badge/PyMuPDF-2.2-00A3E0)

**Dados e armazenamento**<br/>
![PostgreSQL](https://img.shields.io/badge/PostgreSQL%2016-pgvector%20%2B%20RLS-4169E1?logo=postgresql&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20compatible-C72E49?logo=minio&logoColor=white)
![pgAdmin](https://img.shields.io/badge/pgAdmin%204-9.20.0-336791?logo=postgresql&logoColor=white)

**Infraestrutura e qualidade**<br/>
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-stack%20local-2496ED?logo=docker&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-CI-2088FF?logo=githubactions&logoColor=white)
![Jenkins](https://img.shields.io/badge/Jenkins-2.580.3-D24939?logo=jenkins&logoColor=white)
![Dependabot](https://img.shields.io/badge/Dependabot-semanal-025E8C?logo=dependabot&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-0.8.6-D7FF64?logo=ruff&logoColor=black)
![Pytest](https://img.shields.io/badge/Pytest-unit%20%2B%20E2E-0A9EDC?logo=pytest&logoColor=white)

</div>

---

## Sumário

- [Visão geral](#visão-geral)
- [Funcionalidades](#funcionalidades)
- [Arquitetura](#arquitetura)
- [Decisões de projeto](#decisões-de-projeto)
- [Começando](#começando)
- [Serviços e API](#serviços-e-api)
- [Dados e métricas](#dados-e-métricas)
- [Operação](#operação)
- [Testes e CI](#testes-e-ci)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Fluxo de contribuição](#fluxo-de-contribuição)
- [Documentação](#documentação)
- [Licença](#licença)

---

## Visão geral

O **Apache Airflow** cuida do plano offline (ingestão, curadoria por IA com revisão humana, manutenção e métricas). **FastAPI + LangGraph** atendem o plano online (busca híbrida e agente com estado). Os dois compartilham um banco **PostgreSQL 16 + pgvector**, isolado por tenant com Row-Level Security.

> **Exige uma chave da API da OpenAI.** Embeddings, respostas do agente e curadoria chamam a OpenAI. Defina uma `OPENAI_API_KEY` real no `.env`: chave vazia ou o valor de exemplo `sk-proj-replace` falham na inicialização.

## Funcionalidades

| Recurso | O que acontece | Onde |
| :--- | :--- | :--- |
| **Ingestão de documentos** | Arquivos PDF, TXT e Markdown no MinIO (`raw-documents/<tenant_id>/`) recebem hash, são divididos em trechos, viram embeddings e vão para o pgvector. Arquivos sem mudança são ignorados pelo SHA-256, então repetir a execução não gera custo. | DAG `rag_document_ingestion` |
| **Curadoria por IA com revisão humana** | Agentes resumem, classificam e revisam cada documento indexado. Documentos seguros são publicados direto; os que têm dados pessoais, baixa confiança ou falha do agente esperam um operador (24 h, descartados sem resposta). | DAG `rag_document_curation` |
| **Métricas por tenant** | Cada resultado do pipeline é registrado no Postgres. Um projeto dbt, orquestrado pelo Astronomer Cosmos, gera métricas diárias por tenant para BI. | DAG `rag_tenant_metrics` |
| **API de busca e agente** | Busca híbrida (vetorial + texto completo, combinadas com RRF) e um agente LangGraph com memória persistente, sempre restritos ao tenant de `X-Tenant-ID`. O agente pode disparar nova ingestão no Airflow. | `api/` (FastAPI) |

---

## Arquitetura

```mermaid
flowchart LR
    subgraph OFFLINE["Plano offline: Apache Airflow 3.4"]
        direction TB
        MINIO[("MinIO<br/>raw-documents/&lt;tenant&gt;/")]
        ING["rag_document_ingestion"]
        CUR["rag_document_curation<br/>agentes + revisão humana"]
        MET["rag_tenant_metrics<br/>Cosmos + dbt"]
        PRUNE["rag_agent_memory_pruning<br/>diário, 03:00 UTC"]
        MINIO --> ING
        ING -.->|"Asset rag_indexed_documents"| CUR
        ING -.->|"Asset"| MET
        CUR -.->|"Asset rag_curated_documents"| MET
    end

    subgraph DATA["PostgreSQL 16 + pgvector"]
        direction TB
        PUB[("public<br/>documentos, trechos, eventos<br/>RLS forçado")]
        MEM[("agent_memory<br/>checkpoints do LangGraph")]
        AN[("analytics<br/>métricas diárias por tenant")]
    end

    subgraph ONLINE["Plano online: FastAPI + LangGraph"]
        direction TB
        CLIENT["Cliente<br/>X-Tenant-ID"]
        API["FastAPI :8200<br/>busca, chat (SSE), histórico"]
        CLIENT --> API
    end

    ING --> PUB
    CUR --> PUB
    PRUNE --> MEM
    MET -->|"vtx_dbt"| AN
    API -->|"vtx_app, RLS"| PUB
    API --> MEM
    API -.->|"Airflow REST"| ING
```

Os dois planos são implantados de forma independente e só se encontram no PostgreSQL. O Airflow responde pelo trabalho em lote e por toda escrita em `analytics`; a API apenas lê documentos e é dona da memória das conversas. A referência completa do pipeline (tarefas, trigger rules, Assets, tabelas e pontos de extensão) está em [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md).

---

## Decisões de projeto

| Decisão | Motivo |
| :--- | :--- |
| **Row-Level Security por tenant** | A API conecta como `vtx_app` (`NOBYPASSRLS`) e define `app.current_tenant` em cada transação, então um erro da aplicação não vaza dados de outro tenant. |
| **Busca híbrida em SQL** | HNSW (cosseno) e um `tsvector` GIN em português são combinados com Reciprocal Rank Fusion (`k = 60`) dentro de `hybrid_search_chunks()`, cobrindo significado e termos exatos. |
| **Ingestão idempotente** | Deduplicação por SHA-256 antes de qualquer chamada de embedding; um arquivo alterado substitui seus trechos em uma única transação. A API delega a nova ingestão ao Airflow, sem bloquear. |
| **Revisão humana antes de publicar** | Nada sinalizado (dados pessoais, confiança abaixo de 0,6, erro do agente) é gravado sem aprovação; resposta ausente ou vencida significa descarte. |
| **Métricas fora do caminho crítico** | `rag_tenant_metrics` é uma DAG separada, disparada por Assets, então uma falha do dbt nunca bloqueia ingestão ou curadoria. O dbt roda em virtualenv próprio, longe das restrições do Airflow. |
| **Memória do agente limitada** | Os checkpoints têm escopo `<tenant_id>:<thread_id>`, sobrevivem a reinícios e são compactados todo dia com índice funcional e `VACUUM`. |

---

## Começando

**Pré-requisitos:** Docker com Compose v2, `make`, Python 3.11+ e um shell POSIX (Linux, macOS ou WSL).

```bash
git clone https://github.com/ayslans/vtx-rag-agents-airflow.git
cd vtx-rag-agents-airflow

make env          # cria o .env e gera os segredos locais; depois defina OPENAI_API_KEY
make build up     # constrói as imagens e sobe a stack
make dags-sync    # registra as DAGs e falha em erro de importação
make seed         # envia arquivos de exemplo de tenant_alpha e tenant_beta
make dag-ingest   # roda a ingestão; curadoria e métricas seguem sozinhas
```

Experimente a API:

```bash
curl -s -X POST http://127.0.0.1:8200/v1/search \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"query": "Airflow SHA-256 HNSW", "top_k": 3}'

curl -N -X POST http://127.0.0.1:8200/v1/agent/chat \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"message": "Como funciona o isolamento entre tenants?", "thread_id": "demo-01"}'
```

Rodar `make dag-ingest` de novo mostra a deduplicação: todos os arquivos aparecem como `skipped`.

---

## Serviços e API

Todas as portas ficam em `127.0.0.1`.

| Serviço | URL | Acesso |
| :--- | :--- | :--- |
| FastAPI (Swagger UI) | `http://127.0.0.1:8200/docs` | cabeçalho `X-Tenant-ID` |
| Airflow | `http://127.0.0.1:8080` | `admin` / `admin` |
| Console do MinIO | `http://127.0.0.1:9001` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | `127.0.0.1:5632` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| pgAdmin (BI, somente leitura) | `http://127.0.0.1:5050` | `PGADMIN_DEFAULT_EMAIL` / `PGADMIN_DEFAULT_PASSWORD` |
| Jenkins (opcional) | `http://127.0.0.1:8090` | `admin` / `JENKINS_ADMIN_PASSWORD` |

| Método | Endpoint | Para quê |
| :--- | :--- | :--- |
| `GET` | `/health` | Estado do banco e do checkpointer |
| `POST` | `/v1/search` | Busca híbrida restrita ao tenant |
| `POST` | `/v1/agent/chat` | Resposta do agente em SSE (`status`, `sources`, `tool_result`, `token`, `done`) |
| `GET` | `/v1/agent/threads/{thread_id}/history` | Histórico persistido da conversa do tenant |
| `POST` | `/v1/ingestion/trigger` | Inicia `rag_document_ingestion` para o tenant |

---

## Dados e métricas

O pipeline registra cada resultado em tabelas que só recebem inserções: `ingestion_events` (uma linha por arquivo), `curation_decisions` (rota, decisão e quem decidiu: política, operador ou prazo) e `memory_pruning_runs`. O projeto dbt `airflow/dbt/rag_metrics` gera as tabelas diárias do schema `analytics`, com uma linha por tenant e dia UTC:

| Tabela | Principais métricas |
| :--- | :--- |
| `tenant_document_metrics_daily` | documentos indexados, duplicados ignorados, arquivos vazios, trechos criados, totais acumulados |
| `tenant_curation_metrics_daily` | documentos curados, publicados automaticamente, enviados à revisão, com dados pessoais, erros do agente, confiança (média, p50, p90) |
| `tenant_review_metrics_daily` | revisões pedidas, aprovadas, descartadas por operador, vencidas, tempo de revisão (média, p90) |

O acesso é separado por papel: `vtx_dbt` escreve em `analytics` e `vtx_bi` apenas lê. O pgAdmin já traz o servidor "VTX RAG (BI)" configurado para `vtx_bi`; informe `VTX_BI_PASSWORD` ao conectar. `analytics` guarda só agregados e identificadores, nunca o texto dos documentos.

---

## Operação

**Atualizar uma stack existente**, com a stack no ar no passo 3:

1. Acrescente ao `.env` as chaves novas de `.env.example` (ou apague o `.env` e rode `make env`).
2. `make build`
3. `make db-migrate` (migrações SQL idempotentes; também reaplica as senhas dos papéis a partir do `.env`)
4. `make up`
5. `make dags-sync`

Ao sair de uma versão com os ids antigos de DAG, apague-os no Airflow: `rag_minio_pgvector_ingestion` e `rag_document_enrichment`. Sair do Airflow 2.x exige `make reset`, que apaga os volumes locais.

| Tarefa | Comando |
| :--- | :--- |
| Simular ou rodar a limpeza de memória | `make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true` |
| Refazer a curadoria de documentos específicos | `airflow dags trigger rag_document_curation --conf '{"documents": [...]}'` |
| Aprovar um documento sinalizado | Airflow, em *Required Actions*, ou a chamada REST de `docs/architecture/pipeline.md` |
| Acompanhar logs ou abrir o psql | `make logs s=api`, `make db-shell` |

---

## Testes e CI

| Verificação | Comando | Onde roda |
| :--- | :--- | :--- |
| Lint (Ruff) | `make lint` | GitHub Actions, Jenkins |
| Testes unitários (API e Airflow) | `make test` | GitHub Actions, Jenkins |
| Validação do projeto dbt | `make dbt-parse` | GitHub Actions, Jenkins |
| Build das imagens Docker | `docker build` de `airflow/` e `api/` | Jenkins |
| E2E da stack completa (9 checagens) | `make test-e2e` | Local, com `OPENAI_API_KEY` real |

O Jenkins opcional é configurado como código em `infra/jenkins/` e sobe com `make jenkins-up`. Ele executa o `Jenkinsfile` da raiz, que chama os mesmos alvos do Makefile usados no GitHub Actions. Como monta o socket do Docker para construir imagens, o que dá acesso de root ao host, use-o apenas localmente. Um workflow mantém os selos de versão acima em dia com as versões fixadas.

---

## Estrutura do repositório

```text
airflow/
  dags/                 quatro DAGs: ingestão, curadoria, limpeza e métricas por tenant
  plugins/rag_pipeline/ lógica do pipeline (trechos, embeddings, agentes de curadoria, repositório)
  dbt/rag_metrics/      projeto dbt do schema analytics
  tests/                testes unitários do pipeline
api/
  src/                  aplicação FastAPI (domain, application, infrastructure, interfaces)
  tests/                testes unitários da API
infra/
  postgres/             SQL inicial e migrações idempotentes
  jenkins/              imagem, plugins e configuração do Jenkins como código
  pgadmin/, minio/      lista de servidores do pgAdmin e build local do MinIO
scripts/                carga de exemplos, suíte E2E e sincronização dos selos
docs/architecture/      referência do pipeline
Jenkinsfile, Makefile, docker-compose.yml, .env.example
```

---

## Fluxo de contribuição

1. Crie uma branch a partir de `main`.
2. Abra um pull request com o que mudou, por quê e como foi verificado.

O Dependabot propõe atualizações semanais de pacotes, imagens e actions. O PR-Agent comenta a revisão nos pull requests quando o secret `OPENAI_KEY` está cadastrado; quem tem acesso ao repositório pode pedir outra com o comentário `/review`.

---

## Documentação

| Documento | Conteúdo |
| :--- | :--- |
| [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md) | DAGs, contratos de dados, invariantes e pontos de extensão |
| [`CLAUDE.md`](CLAUDE.md) e [`AGENTS.md`](AGENTS.md) | Regras de engenharia para pessoas e agentes de código |
| [`.env.example`](.env.example) | Todas as variáveis de configuração |

---

## Licença

Distribuído sob a [licença MIT](LICENSE).
