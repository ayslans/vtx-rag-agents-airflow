<div align="center">

# vtx-rag-agents-airflow

**Arquitetura de referência para RAG multi-tenant**, com ingestão, curadoria por IA e métricas no Apache Airflow, e busca híbrida e agente com memória em FastAPI + LangGraph.

[![CI main](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?branch=main&event=push&label=CI%20main&logo=githubactions&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=branch%3Amain)
[![Checks de PR](https://img.shields.io/github/actions/workflow/status/ayslans/vtx-rag-agents-airflow/ci.yml?event=pull_request&label=Checks%20de%20PR&logo=github&logoColor=white)](https://github.com/ayslans/vtx-rag-agents-airflow/actions/workflows/ci.yml?query=event%3Apull_request)
[![Licença](https://img.shields.io/badge/Licen%C3%A7a-MIT-green.svg)](LICENSE)

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async%20%2B%20SSE-009688?logo=fastapi&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?logo=pydantic&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-AsyncPostgresSaver-1C3C3C?logo=langchain&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-Embeddings%20%2B%20LLM-412991?logo=openai&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![Astronomer Cosmos](https://img.shields.io/badge/Astronomer%20Cosmos-1.16.0-6B4FBB)
![dbt](https://img.shields.io/badge/dbt--core-1.12.8-FF694B?logo=dbt&logoColor=white)
![PyMuPDF](https://img.shields.io/badge/PyMuPDF-2.2-00A3E0)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL%2016-pgvector%20%2B%20RLS-4169E1?logo=postgresql&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20compatible-C72E49?logo=minio&logoColor=white)
![pgAdmin](https://img.shields.io/badge/pgAdmin%204-9.20.0-336791?logo=postgresql&logoColor=white)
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
- [Começando](#começando)
- [Configuração](#configuração)
- [Dados e métricas](#dados-e-métricas)
- [Containers](#containers)
- [Comandos](#comandos)
- [Arquitetura](#arquitetura)
- [API](#api)
- [Boas práticas](#boas-práticas)
- [Fluxo de contribuição](#fluxo-de-contribuição)
- [Documentação](#documentação)
- [Limitações conhecidas](#limitações-conhecidas)
- [Licença](#licença)

---

## Visão geral

O projeto se divide em dois planos. O **plano offline**, no Apache Airflow, cuida da ingestão, da curadoria por IA com revisão humana, da manutenção e das métricas. O **plano online**, em FastAPI + LangGraph, atende a busca híbrida e o agente com memória persistente.

Os dois compartilham um banco **PostgreSQL 16 + pgvector**, isolado por tenant com Row-Level Security (RLS).

## Funcionalidades

| Área | O que oferece |
| --- | --- |
| Ingestão de documentos | Lê PDF, TXT e Markdown do MinIO (`raw-documents/<tenant_id>/`), divide em trechos, gera embeddings e grava no pgvector. Arquivos sem mudança são ignorados pelo SHA-256 (DAG `rag_document_ingestion`) |
| Curadoria por IA | Agentes resumem, classificam e revisam cada documento indexado. Os seguros são publicados direto (DAG `rag_document_curation`) |
| Revisão humana | Documentos com dados pessoais, baixa confiança ou falha do agente esperam um operador por até 24 h. Sem resposta, a curadoria é descartada |
| Métricas por tenant | Um projeto dbt, orquestrado pelo Astronomer Cosmos, gera tabelas diárias para BI (DAG `rag_tenant_metrics`) |
| Busca híbrida | Combina busca vetorial e texto completo em português, sempre restrita ao tenant |
| Agente | Responde em streaming, lembra a conversa e pode disparar nova ingestão no Airflow |
| Manutenção | Remove conversas inativas e compacta a memória do agente (DAG `rag_agent_memory_pruning`) |

## Começando

**Requisitos:** Docker com Compose v2, `make`, `openssl`, Python 3.11+ e um shell POSIX (Linux, macOS ou WSL). É preciso ter uma chave da API da OpenAI: embeddings, agente e curadoria a utilizam, com custo por uso.

```bash
git clone https://github.com/ayslans/vtx-rag-agents-airflow.git
cd vtx-rag-agents-airflow
make env
```

Defina uma `OPENAI_API_KEY` real no `.env` criado. A API não inicia com a chave vazia ou com o valor de exemplo. Depois, suba a stack e carregue os exemplos:

```bash
make build up     # constrói as imagens e sobe a stack
make dags-sync    # registra as DAGs e aponta erros de importação
make seed         # envia arquivos de exemplo de tenant_alpha e tenant_beta
make dag-ingest   # inicia a ingestão; curadoria e métricas seguem sozinhas
```

**Experimentando a API.** Quando a ingestão terminar, faça uma busca e uma pergunta ao agente:

```bash
curl -s -X POST http://127.0.0.1:8200/v1/search \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"query": "Airflow SHA-256 HNSW", "top_k": 3}'

curl -N -X POST http://127.0.0.1:8200/v1/agent/chat \
  -H "Content-Type: application/json" -H "X-Tenant-ID: tenant_alpha" \
  -d '{"message": "Como funciona o isolamento entre tenants?", "thread_id": "demo-01"}'
```

**Vendo a deduplicação.** Rode `make dag-ingest` de novo: todos os arquivos aparecem como `skipped`.

## Configuração

`make env` copia o `.env.example` para o `.env` e gera `AIRFLOW_JWT_SECRET`, `VTX_DBT_PASSWORD`, `VTX_BI_PASSWORD`, `PGADMIN_DEFAULT_PASSWORD` e `JENKINS_ADMIN_PASSWORD`. Um `.env` existente não é alterado. As senhas do PostgreSQL, do MinIO e do Airflow ficam com o valor de exemplo; troque-as antes do primeiro `make up`.

| Variável | Valor |
| --- | --- |
| `OPENAI_API_KEY` | Chave real da OpenAI, obrigatória |
| `EMBEDDING_MODEL` e `EMBEDDING_DIMENSIONS` | Modelo e dimensão dos embeddings, iguais na ingestão e na busca. O banco usa `vector(1536)`: outra dimensão exige migração |
| `LLM_MODEL` | Modelo do agente (padrão `gpt-4o-mini`) |
| `CURATION_MODEL` | Modelo da curadoria (opcional, padrão `gpt-4o-mini`) |
| `CURATION_MAX_CHARS` | Limite de texto enviado à curadoria por documento (opcional, padrão `12000`) |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` e `POSTGRES_DB` | Administrador e banco do PostgreSQL |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` e `MINIO_BUCKET_RAW` | Acesso ao MinIO e bucket dos documentos |
| `AIRFLOW_WWW_USER` e `AIRFLOW_WWW_PASSWORD` | Usuário do Airflow, também usado pela API para disparar a ingestão |
| `AIRFLOW_JWT_SECRET` | Segredo compartilhado pelos serviços do Airflow |
| `VTX_DBT_PASSWORD` e `VTX_BI_PASSWORD` | Senhas dos papéis de métricas no banco |

`CURATION_MODEL` e `CURATION_MAX_CHARS` não estão no `.env.example`; acrescente-as ao `.env` se quiser mudar o padrão. As portas e as demais variáveis estão em [`.env.example`](.env.example).

## Dados e métricas

**Eventos do pipeline.** Cada resultado fica registrado em tabelas de histórico:

- `ingestion_events` guarda uma linha por arquivo em cada execução.
- `curation_decisions` guarda a rota, a decisão e quem decidiu: política, operador ou prazo.
- `memory_pruning_runs` guarda as limpezas da memória do agente.

**Métricas diárias.** O projeto dbt `airflow/dbt/rag_metrics` gera as tabelas do schema `analytics`, com uma linha por tenant e dia UTC:

| Tabela | Principais métricas |
| --- | --- |
| `tenant_document_metrics_daily` | Documentos indexados, duplicados ignorados, arquivos vazios, trechos criados e totais acumulados |
| `tenant_curation_metrics_daily` | Documentos curados, publicados automaticamente, enviados à revisão, com dados pessoais, erros do agente e confiança (média, p50, p90) |
| `tenant_review_metrics_daily` | Revisões pedidas, aprovadas, descartadas por operador, vencidas e tempo de revisão (média, p90) |

**Papéis de acesso.** A API entra no banco como `vtx_app`, sujeita à RLS. O dbt usa `vtx_dbt`, que escreve em `analytics`. As ferramentas de BI usam `vtx_bi`, que só lê esse schema. `analytics` guarda agregados e identificadores, nunca o texto dos documentos.

**Consultando no pgAdmin.** O servidor "VTX RAG (BI)" já vem cadastrado para `vtx_bi`; informe `VTX_BI_PASSWORD` ao conectar. O `infra/pgadmin/servers.json` assume o banco `vtx_rag`; ajuste-o se mudar `POSTGRES_DB`.

## Containers

Todas as portas são publicadas só em `127.0.0.1`.

| Serviço | Endereço | Acesso |
| --- | --- | --- |
| FastAPI (Swagger UI) | `http://127.0.0.1:8200/docs` | Cabeçalho `X-Tenant-ID` nas rotas `/v1` |
| Airflow | `http://127.0.0.1:8080` | `AIRFLOW_WWW_USER` / `AIRFLOW_WWW_PASSWORD` (padrão `admin` / `admin`) |
| Console do MinIO | `http://127.0.0.1:9001` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL | `127.0.0.1:5632` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| pgAdmin | `http://127.0.0.1:5050` | `PGADMIN_DEFAULT_EMAIL` / `PGADMIN_DEFAULT_PASSWORD` |
| Jenkins (opcional) | `http://127.0.0.1:8090` | `admin` / `JENKINS_ADMIN_PASSWORD` |

**Atualizando uma stack existente.** Mantenha a stack no ar durante o passo 3:

1. Acrescente ao `.env` as chaves novas do `.env.example` e preencha as que estiverem vazias.
2. Rode `make build`.
3. Rode `make db-migrate`. As migrações podem ser repetidas e reaplicam as senhas de `vtx_dbt` e `vtx_bi`.
4. Rode `make up`.
5. Rode `make dags-sync`.

Se a versão anterior usava as DAGs `rag_minio_pgvector_ingestion` e `rag_document_enrichment`, apague-as no Airflow. A saída do Airflow 2.x exige `make reset`, que **apaga o banco e os arquivos do MinIO**.

**Aprovando um documento sinalizado.** Abra *Required Actions* no Airflow e escolha `Publicar` ou `Descartar`. A chamada REST equivalente está em [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md).

**Refazendo a curadoria.** Informe o tenant e o id de cada documento:

```bash
docker compose exec airflow-scheduler airflow dags trigger rag_document_curation \
  --conf '{"documents": [{"tenant_id": "tenant_alpha", "doc_id": "ID_DO_DOCUMENTO"}]}'
```

**Limpando a memória do agente.** A DAG `rag_agent_memory_pruning` nasce pausada. `make dag-prune` faz uma simulação e também ativa a DAG. A partir daí, ela roda todo dia às 03:00 UTC e **apaga de fato** as conversas inativas há mais de 30 dias. Para continuar só com simulações, pause-a de novo no Airflow.

**Jenkins local.** `make jenkins-up` sobe um servidor configurado como código em `infra/jenkins/`, que executa o `Jenkinsfile` da raiz. Ele monta o socket do Docker, o que equivale a acesso de root ao host. Use-o apenas localmente.

## Comandos

| Comando | Função |
| --- | --- |
| `make help` | Lista os comandos disponíveis |
| `make env` | Cria o `.env` e gera os segredos locais |
| `make build` | Constrói as imagens do Airflow, do MinIO e da API |
| `make up` / `make down` | Sobe ou para a stack, mantendo os dados |
| `make ps` | Mostra o estado dos containers |
| `make logs s=api` | Acompanha os logs de um serviço |
| `make db-shell` | Abre o `psql` no container do PostgreSQL |
| `make db-migrate` | Aplica as migrações SQL na stack no ar |
| `make reset` | Remove os containers e **apaga os dados** |
| `make seed` | Envia os documentos de exemplo ao MinIO |
| `make dags-sync` | Registra as DAGs e lista erros de importação |
| `make dag-ingest TENANT=tenant_alpha` | Inicia a ingestão de um tenant (padrão: todos) |
| `make dag-prune RETENTION=30 KEEP_LAST=2 DRY_RUN=true` | Simula a limpeza da memória; com `DRY_RUN=false`, apaga |
| `make venv` | Cria o `.venv` com as dependências de lint e testes |
| `make lint` / `make lint-fix` | Verifica ou corrige o código com Ruff |
| `make test` | Testes unitários da API e do pipeline (Pytest) |
| `make ci` | Lint e testes unitários |
| `make dbt-parse` | Valida o projeto dbt, sem banco |
| `make test-e2e` | Nove checagens na stack no ar, com chave real da OpenAI |
| `make jenkins-up` | Sobe o Jenkins local |

Rode `make venv` antes dos comandos de lint, de testes unitários e do E2E.

## Arquitetura

Monorepo com duas aplicações Python independentes, que compartilham o PostgreSQL. A API também chama o Airflow por REST para iniciar a ingestão.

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
        ING -.->|"Asset rag_indexed_documents"| MET
        CUR -.->|"Asset rag_curated_documents"| MET
    end

    subgraph DATA["PostgreSQL 16 + pgvector"]
        direction TB
        PUB[("public<br/>documentos, trechos, eventos<br/>RLS forçada")]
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
    PUB --> MET
    MET -->|"vtx_dbt"| AN
    API -->|"vtx_app, RLS"| PUB
    API --> MEM
    API -.->|"Airflow REST"| ING
```

```
airflow/
├── dags/                    quatro DAGs: ingestão, curadoria, limpeza e métricas
├── plugins/rag_pipeline/    lógica do pipeline: trechos, embeddings, curadoria, repositório
├── dbt/rag_metrics/         projeto dbt do schema analytics
└── tests/                   testes unitários do pipeline
api/
├── src/
│   ├── domain/              entidades e contratos, sem I/O
│   ├── application/         grafo do agente e serviço
│   ├── infrastructure/      adaptadores: busca, embeddings, cliente do Airflow, configuração
│   └── interfaces/http/     rotas FastAPI e schemas Pydantic
└── tests/                   testes unitários da API
infra/
├── postgres/                SQL inicial e migrações
├── jenkins/                 imagem, plugins e configuração como código
├── pgadmin/                 servidor de BI cadastrado
└── minio/                   build local do MinIO
scripts/                     carga de exemplos, suíte E2E e sincronização dos selos
docs/                        referência do pipeline, documentos de design e planos
```

**Decisões que sustentam a arquitetura**

- **Isolamento no banco.** A API usa o papel `vtx_app` (`NOBYPASSRLS`) e define `app.current_tenant` na transação de cada busca. A RLS limita as linhas ao tenant definido.
- **Busca híbrida em SQL.** `hybrid_search_chunks()` combina HNSW (cosseno) e `tsvector` em português com Reciprocal Rank Fusion (`k = 60`), cobrindo significado e termos exatos.
- **Ingestão idempotente.** O SHA-256 é conferido antes de qualquer chamada de embedding. Um arquivo alterado substitui seus trechos em uma única transação.
- **Revisão antes de publicar.** Dados pessoais, confiança abaixo de 0,6 ou erro do agente exigem aprovação. A revisão protege a publicação da curadoria (resumo, tópicos e avaliação); os trechos já ficam disponíveis na busca após a ingestão.
- **Métricas fora do caminho crítico.** `rag_tenant_metrics` é uma DAG separada, disparada por Assets e todo dia às 04:00 UTC. Uma falha do dbt não bloqueia a ingestão nem a curadoria.
- **Memória com escopo.** Cada conversa é gravada como `<tenant_id>:<thread_id>` e permanece após reiniciar a API.

## API

| Método | Rota | Função |
| --- | --- | --- |
| `GET` | `/health` | Estado da API e do banco |
| `POST` | `/v1/search` | Busca híbrida restrita ao tenant |
| `POST` | `/v1/agent/chat` | Resposta do agente em SSE |
| `GET` | `/v1/agent/threads/{thread_id}/history` | Histórico da conversa |
| `POST` | `/v1/ingestion/trigger` | Inicia a ingestão do tenant no Airflow |

- Toda rota `/v1` exige o cabeçalho `X-Tenant-ID`; sem ele, a resposta é 400.
- O chat emite os eventos `status`, `sources`, `tool_result`, `token` e `done`. Sem `thread_id`, a API cria um e o informa no primeiro evento.
- Se o Airflow não responder, `/v1/ingestion/trigger` devolve 502.

## Boas práticas

**Código**
- Na API, as dependências apontam para o domínio: `interfaces → application → domain ← infrastructure`.
- DAGs finas; a lógica fica em `airflow/plugins/rag_pipeline/`.
- Funções curtas, early returns e ternário só em linha única, nunca aninhado.

**Testes**
- Testes unitários usam clientes falsos: não chamam a OpenAI nem um banco real.
- Antes de abrir PR, rode `make ci`. Mudança em DAG pede também `make dags-sync`; em `airflow/dbt/`, `make dbt-parse`.
- O GitHub Actions roda lint, testes unitários e validação do dbt. O Jenkins acrescenta o build das imagens. O E2E roda só localmente.
- O CI usa o Ruff 0.8.6, e o `make venv` instala uma versão mais nova. Para repetir o resultado do CI, rode `.venv/bin/pip install ruff==0.8.6`.

**Segurança**
- Nenhum segredo novo no repositório; configuração por variáveis de ambiente.
- Toda consulta a documentos define o tenant na transação e usa SQL parametrizado.
- Entrada validada com Pydantic, com limites em cada campo.

## Fluxo de contribuição

1. Crie uma branch a partir de `main` (`feat/...`, `fix/...`, `docs/...`).
2. Use Conventional Commits com escopo, como `feat(api): ...`.
3. Abra um pull request com o que mudou, por quê e como foi verificado.

O Dependabot propõe atualizações toda segunda-feira. Um workflow mantém os selos de versão deste README iguais às versões fixadas no projeto. O PR-Agent comenta a revisão nos pull requests quando o secret `OPENAI_KEY` está cadastrado; quem tem acesso ao repositório pode pedir outra com o comentário `/review`.

## Documentação

| Documento | Conteúdo |
| --- | --- |
| [`docs/architecture/pipeline.md`](docs/architecture/pipeline.md) | DAGs, contratos de dados, invariantes e pontos de extensão |
| [`CLAUDE.md`](CLAUDE.md) e [`AGENTS.md`](AGENTS.md) | Regras de engenharia para pessoas e agentes de código |
| [`.env.example`](.env.example) | Modelo das variáveis de ambiente |
| [`docs/superpowers/specs/`](docs/superpowers/specs/) | Documentos de design |
| [`docs/superpowers/plans/`](docs/superpowers/plans/) | Planos de implementação |

## Limitações conhecidas

- **Sem autenticação na API:** o tenant vem do cabeçalho `X-Tenant-ID`. Fora do ambiente local, use a API atrás de um gateway autenticado.
- **Senha fixa do `vtx_app`:** ela está no SQL inicial, no `docker-compose.yml` e no padrão da API. Troque-a antes de qualquer uso fora do ambiente local.
- **Revisão compartilhada:** qualquer usuário do Airflow com permissão sobre as tarefas pode responder às revisões de todos os tenants.
- **Fila de curadoria:** há uma execução por vez, e uma revisão pendente pode atrasar as seguintes por até 24 h.
- **Build do MinIO:** a imagem é compilada da versão mais recente do código-fonte, então o resultado pode variar entre builds.

## Licença

Distribuído sob a [licença MIT](LICENSE).

---

<div align="center">

Apache Airflow · FastAPI · LangGraph · PostgreSQL

</div>
