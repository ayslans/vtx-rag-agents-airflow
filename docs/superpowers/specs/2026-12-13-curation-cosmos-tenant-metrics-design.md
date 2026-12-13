# Curadoria, persistência de eventos e métricas por tenant com Cosmos: design

Data: 2026-12-13. Status: aguardando aprovação final (perguntas do revisor resolvidas).

## Intenção

O projeto deve ser compreensível para quem chega depois, humano ou agente de IA. Hoje os nomes descrevem tecnologia ou uma ação genérica ("enrichment"), e não a função. Além disso, operadores não têm visão consolidada, por tenant, do que o pipeline fez: quantos documentos entraram, quantos foram curados, quantos passaram por revisão humana e com qual resultado. Parte desses fatos nem fica no banco do RAG: está em logs, XCom ou no banco de metadados do Airflow.

Este trabalho entrega quatro coisas:

1. Um documento de arquitetura do pipeline escrito para que um agente de IA consiga estendê-lo, incluindo onde e como o Cosmos se encaixa.
2. Nomes funcionais: "enrichment" vira "curation" (curadoria) em código, configuração, DAG e dados.
3. Persistência no Postgres de todo resultado de pipeline que hoje só existe em log, XCom ou metadados do Airflow.
4. Métricas por tenant (documentos, curadoria, revisão humana) modeladas em dbt e orquestradas pelo Astronomer Cosmos, lidas por operadores via BI e pgAdmin.

## Público e uso

Operadores da plataforma, não tenants. As métricas são tabelas no Postgres (schema `analytics`) consumidas por ferramenta de BI ou pelo pgAdmin. Não há rota de API nova.

## Metas

- Um agente de IA lê `docs/architecture/pipeline.md` e sabe: DAGs, tasks, contratos de dados (Assets, `conf`, tabelas, chaves JSON), invariantes de segurança e os pontos de extensão.
- Nenhum nome de DAG, módulo, variável ou chave de dados do pipeline descreve ação genérica; cada um diz a função.
- Toda saída de execução do pipeline (resultado por arquivo da ingestão, decisão de curadoria, estatística de pruning) vira linha no banco `vtx_rag`.
- Métricas diárias por tenant atualizadas minutos após cada ingestão ou curadoria e uma vez por dia, com testes dbt como portões de qualidade.
- pgAdmin disponível localmente, já apontando para o banco.

## Não metas

- Rota de métricas na API ou visão por tenant final.
- Dashboards prontos em ferramenta de BI.
- Ferramenta de migração genérica (Alembic). Ver "Migrações".
- Mudar RLS da API, o contrato HTTP ou o comportamento do HITL (prazo, opções, default).

## Antimetas (falha mesmo que funcione)

- Falha no dbt ou no Cosmos interromper ingestão ou curadoria.
- Usuário de BI enxergar conteúdo de documento, trecho ou PII. O schema `analytics` só tem agregados e identificadores; a role de BI não lê `public`.
- Senha nova fixa em SQL, compose ou código (a dívida existente de `vtx_app` não é replicada).
- Renomeação deixar dados antigos órfãos (documentos já curados sem a chave nova).

## Abordagem escolhida (A) e alternativas

**A, escolhida:** DAG própria `rag_tenant_metrics` com `DbtDag` do Cosmos, agendada pelos Assets da ingestão e da curadoria e por um horário diário. dbt instalado num virtualenv isolado dentro da imagem do Airflow; Cosmos em `ExecutionMode.LOCAL` apontando para esse executável. Métricas desacopladas: falha não afeta o pipeline; sem bloqueio por HITL pendente.

**B, descartada:** `DbtTaskGroup` no fim da ingestão e da curadoria. Acopla falhas e faz as métricas de curadoria esperarem o HITL (até 24h) por causa de `max_active_runs=1`.

**C, descartada:** dbt em imagem separada (`ExecutionMode.DOCKER`/`KUBERNETES`). Exige expor o Docker ao Airflow no compose local; desproporcional.

**Sem Cosmos, descartada:** views SQL e um `@task`. Contraria o pedido e perde os testes dbt.

## Design

### 1. Documento de arquitetura para agentes

`docs/architecture/pipeline.md`, em português, denso e factual. Seções: visão geral (diagrama mermaid dos fluxos), cada DAG (gatilho, parâmetros, tasks em ordem, regras de trigger, retries), contratos (payloads de Asset e `conf`, tabelas e colunas, chaves JSON em `documents.metadata`), invariantes (RLS, superusuário no Airflow com `WHERE tenant_id` explícito, nada sinalizado gravado sem aprovação, falha parcial), pontos de extensão (novo agente de curadoria, novo modelo dbt, nova fonte de evento) e a seção "Cosmos e dbt" (onde fica o projeto, como roda, como adicionar modelo e teste). `CLAUDE.md` passa a apontar para ele em vez de repetir os fluxos em detalhe; `README.md` mantém a visão de produto e aponta para ele.

### 2. Nomes funcionais

| Hoje | Depois |
|---|---|
| DAG `rag_minio_pgvector_ingestion` (`rag_ingestion_dag.py`) | `rag_document_ingestion` (`rag_document_ingestion_dag.py`) |
| DAG `rag_document_enrichment` (`rag_enrichment_dag.py`) | `rag_document_curation` (`rag_document_curation_dag.py`) |
| `agent_memory_pruning_dag.py` | `rag_agent_memory_pruning_dag.py` (id já funcional, mantido) |
| `rag_pipeline/enrichment.py`, `EnrichmentAgents`, `merge_enrichment` | `rag_pipeline/curation.py`, `CurationAgents`, `merge_curation` (demais funções seguem o mesmo critério) |
| `VectorRepository.save_enrichment` | `save_curation` |
| `ENRICHMENT_MODEL`, `ENRICHMENT_MAX_CHARS` | `CURATION_MODEL`, `CURATION_MAX_CHARS` (sem fallback para os nomes antigos; notas de upgrade no README) |
| `documents.metadata->'enrichment'` | `documents.metadata->'curation'` (migração de dados, abaixo) |
| `airflow/tests/test_enrichment.py` | `airflow/tests/test_curation.py` |

A API usa o id da DAG de ingestão (`AIRFLOW_DAG_ID` em `config.py`, `.env.example`, compose, E2E, Makefile): todos mudam juntos. Histórico de execuções das DAGs antigas fica sob os ids antigos no Airflow; o README instrui `airflow dags delete <id antigo>` opcional.

### 3. Persistência de eventos do pipeline

Novas tabelas em `public` do banco `vtx_rag`, todas com `tenant_id` quando aplicável, RLS habilitado e forçado como as existentes (a API não recebe grant nelas):

Essas tabelas são histórico append-only: sem foreign key para `documents`, porque `upsert_document` recria o documento (novo `id`) quando o arquivo muda e um `ON DELETE CASCADE` apagaria o histórico que alimenta as métricas. `document_id` é referência lógica.

- `ingestion_events`: uma linha por arquivo concluído por execução. Colunas: `id`, `run_id`, `tenant_id`, `source_uri`, `content_hash`, `document_id` (nulo se `skipped`/`empty`), `status` (`indexed`, `skipped`, `empty`), `chunk_count`, `created_at`. Gravada por `ingest_document` ao final do processamento de cada arquivo. Arquivos que falham todas as tentativas não geram linha (ficam visíveis no Airflow); documentado como limite.
- `curation_decisions`: uma linha por documento curado por execução, única em `(run_id, document_id)` (upsert, idempotente em retry). Colunas: `run_id`, `tenant_id`, `document_id`, `route` (`automatic`, `human_review`, `not_curated`), `decision` (`published`, `discarded`, `skipped_no_text`), `decision_source` (`policy` na rota automática, `operator` quando um humano respondeu, `timeout` quando o prazo expirou e valeu o default, `unknown` se o Airflow não permitir distinguir), `contains_pii`, `confidence`, `agent_error` (bool), `review_requested_at` (nulo fora da rota humana), `decided_at`, `model`. Gravada por `publish` (rota automática), por `publish_reviewed` (rota humana, inclusive descarte e expiração) e por `keep_with_text` (documento sem texto, rota `not_curated`). `review_requested_at` é o horário em que `build_requests` monta o pedido, levado por XCom junto do item; `decided_at` é o horário de execução de quem grava. O builder verifica se a saída do `HITLOperator` no 3.4.1 identifica resposta humana versus timeout; se não identificar, usa `unknown` e documenta o limite. Índices que falham todas as tentativas antes do `merge` não geram linha (visíveis no Airflow).
- `memory_pruning_runs`: uma linha por execução de `rag_agent_memory_pruning` com os campos de `PruningStats.to_dict()` e `run_id`, `dry_run`, `vacuumed`, `created_at`. Sem `tenant_id` (memória é global).

Toda escrita segue as regras do pipeline: SQL parametrizado, `WHERE`/valores de `tenant_id` explícitos, lógica no plugin (`rag_pipeline`) testada com fakes, DAG só faz fiação.

A DAG de curadoria passa a emitir o Asset `rag_curated_documents` ao final (em `publish` e `publish_reviewed`, via reduce com `all_done_min_one_success` ou equivalente que não dependa do HITL de todos os documentos terminar; o builder escolhe a forma, mantendo que um HITL pendente não impede a emissão para os documentos já decididos).

### 4. Métricas com dbt e Cosmos

- Projeto dbt em `airflow/dbt/rag_metrics/` (montado no container como os DAGs). Sources: `documents`, `document_chunks`, `ingestion_events`, `curation_decisions`. Modelos em staging (`stg_*`, views) e marts (tabelas) no schema `analytics`:
  Dia é sempre a data em UTC (não há fuso por tenant).
  - `tenant_document_metrics_daily`: por `tenant_id` e dia, documentos indexados, duplicatas puladas, arquivos vazios, pedaços criados, total acumulado de documentos e pedaços.
  - `tenant_curation_metrics_daily`: por `tenant_id` e dia, documentos curados, publicados automaticamente, enviados a revisão, com PII, com falha de agente, confiança média e percentis.
  - `tenant_review_metrics_daily`: por `tenant_id` e dia, revisões solicitadas, aprovadas, descartadas por operador, expiradas (`timeout`), tempo médio e p90 entre solicitação e decisão.
- Testes dbt: `not_null` em `tenant_id` e dia, `unique` combinando `tenant_id` e dia em cada mart, `accepted_values` para `status`, `route` e `decision`. Nenhum mart expõe texto de documento.
- Profile dbt por `profiles.yml` com `env_var()` (coerente com `PipelineConfig.from_env()`, sem conexões do Airflow).
- DAG `rag_tenant_metrics` em `airflow/dags/rag_tenant_metrics_dag.py`: `DbtDag` com `ProjectConfig`, `ProfileConfig` (arquivo), `ExecutionConfig(execution_mode=LOCAL, dbt_executable_path=<venv>/bin/dbt)`, agendamento `AssetOrTimeSchedule` combinando `rag_indexed_documents`, `rag_curated_documents` e cron diário 04:00 UTC (depois do pruning de 03:00), `max_active_runs=1`, `catchup=False`.
- Imagem do Airflow: `astronomer-cosmos` com versão fixa em `airflow/requirements.txt` (dentro das constraints 3.4.1). Preferência: a versão estável mais recente (1.16.0 em 2026-12) se rodar com Airflow 3.4.1. Se nenhuma estável for compatível, decisão do usuário: usar uma versão de desenvolvimento do Cosmos (alfa/rc no PyPI ou commit da branch principal), sempre fixada (`==<versão>` ou `@<sha do commit>`), nunca branch flutuante; registrar no README e no CLAUDE.md o motivo e o gatilho para voltar a uma estável. Baixar o Airflow ou abandonar o Cosmos não são aceitos; `dbt-core` e `dbt-postgres` com versões fixas num virtualenv separado criado no `airflow/Dockerfile`.
- CI: novo job que roda `dbt parse` do projeto (não exige banco). Testes do plugin continuam sem Airflow e sem dbt.

### 5. Roles e segredos

- `vtx_dbt`: LOGIN, `BYPASSRLS` (agrega todos os tenants), `SELECT` nas sources, `USAGE`/`CREATE` em `analytics`. Senha `VTX_DBT_PASSWORD`.
- `vtx_bi`: LOGIN, `NOBYPASSRLS`, só `USAGE` e `SELECT` em `analytics` (incluindo `ALTER DEFAULT PRIVILEGES` para tabelas futuras criadas por `vtx_dbt`). Senha `VTX_BI_PASSWORD`.
- O serviço `postgres` recebe `VTX_DBT_PASSWORD` e `VTX_BI_PASSWORD` no environment para o `04-apply-migrations.sh`; `make db-migrate` passa as mesmas variáveis por `psql -v`. A senha fixa de `vtx_app` continua fora do escopo (dívida registrada no CLAUDE.md).
- Senhas vêm do `.env`; `make env` gera valores aleatórios como já faz com `AIRFLOW_JWT_SECRET`; compose falha cedo se faltarem (`${VAR:?...}`).

### 6. pgAdmin

- Serviço `pgadmin` no compose, imagem `dpage/pgadmin4` com tag fixa, porta `127.0.0.1:${PGADMIN_PORT:-5050}`, volume `pgadmin_data` para persistir configuração.
- `PGADMIN_DEFAULT_EMAIL` e `PGADMIN_DEFAULT_PASSWORD` do `.env` (senha gerada por `make env`).
- `servers.json` montado com uma conexão pré-cadastrada "VTX RAG (BI)" usando `vtx_bi`, sem senha salva. Operadores que precisarem de acesso administrativo cadastram manualmente.

### 7. Migrações

Os SQL de `infra/postgres/` só rodam com volume vazio. Novo diretório `infra/postgres/migrations/` com scripts idempotentes numerados (`001_rename_enrichment_to_curation.sql`, `002_pipeline_event_tables.sql`, `003_analytics_schema_and_roles.sql`). Um `infra/postgres/04-apply-migrations.sh` aplica todos no init (volume novo); `make db-migrate` aplica os mesmos arquivos numa stack existente via `psql` no container, passando senhas por variáveis `psql -v`. Fonte única; sem tabela de controle de versão (os scripts são idempotentes). `001` move `metadata->'enrichment'` para `metadata->'curation'` só onde a chave antiga existe. `002` cria as tabelas e faz backfill a partir do estado atual, para as métricas não começarem vazias: uma linha `indexed` em `ingestion_events` por documento existente (`run_id = 'backfill'`, `created_at = documents.created_at`) e uma linha `published` em `curation_decisions` por documento com `metadata->'curation'` (`run_id = 'backfill'`, `decision_source = 'unknown'`, `route` inferida: `human_review` se a revisão indicava PII, confiança < 0.6 ou erro de agente, senão `automatic`; `decided_at = documents.updated_at`). Descartes anteriores ao upgrade não deixaram rastro e não são recuperáveis; documentado. O backfill é idempotente (`ON CONFLICT DO NOTHING` por `run_id`, `document_id`).

Ordem de upgrade documentada no README: atualizar `.env`, `make build`, `make db-migrate`, `make up`, `make dags-sync`.

### 8. Testes e verificação

- Unitários (`airflow/tests`, fakes): escrita de `ingestion_events`, `curation_decisions` (incluindo upsert idempotente e rota humana com descarte), `memory_pruning_runs`; renomeações cobertas pelos testes existentes migrados.
- Teste de estrutura das DAGs (padrão AST já existente): `rag_tenant_metrics` usa `LOCAL` e o executável do venv; curadoria emite `rag_curated_documents`.
- CI: `ruff`, pytest das duas suítes, `dbt parse`.
- E2E (exige `OPENAI_API_KEY` real): ids novos das DAGs; nova checagem 9: após curadoria, `rag_tenant_metrics` roda com sucesso e `analytics.tenant_document_metrics_daily` tem linha para `tenant_alpha` e `tenant_beta`; `vtx_bi` lê `analytics` e falha ao ler `public.documents`.

## Restrições herdadas (CLAUDE.md)

SQL parametrizado; `WHERE tenant_id` explícito no pipeline; lógica no plugin sem importar `airflow`; DAGs só com `airflow.sdk`; portas só em `127.0.0.1`; versões fixas; `make ci` verde; contrato de payload de Asset muda em conjunto (`build_indexed_event`, `flatten_asset_extras`, `documents_from_conf`).

## Deixado ao builder

- Versões exatas de `astronomer-cosmos`, `dbt-core`, `dbt-postgres` e da imagem do pgAdmin, confirmadas contra Airflow 3.4.1 e suas constraints.
- Forma exata de emitir `rag_curated_documents` sem esperar HITL de todos os documentos.
- Granularidade de staging e materializações intermediárias do dbt.
- Se a renomeação de funções auxiliares (ex.: `partition_by_review`) for necessária além das listadas, seguir o mesmo critério funcional.

## Calls feitos sem confirmação explícita

- "Toda persistência ao Postgres" interpretado como: todo resultado de execução do pipeline vira linha no `vtx_rag` (ingestão, curadoria, pruning).
- Renomear também a DAG de ingestão para `rag_document_ingestion` (descrevia tecnologia, não função).
- pgAdmin pré-configurado com a role de BI, não com o superusuário.
- Execução diária de métricas às 04:00 UTC.
- Tabelas de eventos append-only sem FK; backfill a partir do estado atual; dia em UTC; `decision_source` para separar decisão humana de expiração; documentos sem texto registrados como `not_curated`.
- `ingestion_events` registra `skipped` a cada reexecução: "duplicatas puladas" mede tentativas de reingestão, não documentos distintos.
