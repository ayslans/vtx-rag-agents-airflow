# Design: Airflow 3 + enriquecimento multiagente com aprovação humana

Data: 2026-12-12. Status: decisões tomadas pelo assistente (o usuário pulou a etapa de perguntas e pediu o plano). Toda decisão abaixo marcada com **[call]** é revisável.

## Intenção

Levar para esta arquitetura de referência os padrões do `astronomer/multi-agent-airflow-pipeline`: agentes de LLM como tasks do Airflow, ramos em paralelo, aprovação humana (HITL) e disparo por evento. O domínio deles (roteiros de TV) não se aproveita; a mecânica sim. O resultado precisa servir ao RAG que já existe, não ser uma demo lateral.

## O que será construído

1. **Migração Airflow 2.10.4 → 3.4.1** (pré-requisito: `airflow.sdk`, Assets e operadores HITL só existem no 3.x; HITL desde 3.1). **[call]** 3.4.1 é a versão estável mais recente (PyPI, 2026-12-11); com 3.4 o HITL usa o estado nativo `awaiting_input` em vez de deferral.
2. **DAG `rag_document_enrichment`**, disparada pelo Asset `rag_indexed_documents` que a DAG de ingestão emite com a lista de documentos indexados. Por documento, três agentes em paralelo: `summarize` (resumo), `classify` (tópicos), `review` (qualidade e PII). Um passo determinístico une os resultados. Documentos sem sinal de risco são publicados direto; documentos sinalizados vão para um `HITLOperator` ("Publicar" / "Descartar"). Publicar grava em `documents.metadata.enrichment`.

## Objetivos

- Ingestão continua idêntica para quem dispara; enriquecimento roda sozinho depois dela.
- Nenhum metadado gerado por IA sobre documento sinalizado é persistido sem aprovação humana.
- Tudo funciona em modo mock (sem `OPENAI_API_KEY`): CI e E2E continuam sem chave.

## Não objetivos

- Kafka, Weaviate, Astro CLI, `aryn-sdk`: o repositório de referência usa, nós não. Asset nativo substitui Kafka; pgvector substitui Weaviate.
- Expor o enriquecimento na API online (`/v1/search`, agente LangGraph). Fica como próximo passo.
- Mudança de schema SQL: `documents.metadata` já é JSONB.
- CeleryExecutor: LocalExecutor continua.

## Antiobjetivos (falha mesmo que "funcione")

- Quebrar o isolamento por tenant: o Airflow ignora RLS, então todo SQL novo leva `WHERE tenant_id = %s`.
- HITL bloqueando CI/E2E ou ficando pendente para sempre: timeout com default seguro "Descartar".
- Copiar código do repositório da Astronomer (sem licença publicada): só padrões.

## Restrições

- Regras do `CLAUDE.md` continuam valendo (DAG fina, lógica em `rag_pipeline`, testes com fakes, mock obrigatório, SQL parametrizado).
- `airflow/tests` roda no CI **sem Airflow instalado**: módulos do plugin importados por testes não podem importar `airflow`.
- Portas só em `127.0.0.1`.

## Abordagens consideradas

| Abordagem | Troca | Decisão |
|---|---|---|
| A. `airflow-ai-sdk` (`@task.agent`) + `pydantic-ai`, como a referência | Fiel ao repo da Astronomer; mas `airflow-ai-sdk` está em 0.1.8 com `pydantic-ai-slim>=0.4` enquanto `pydantic-ai` já está em 2.81: dependência fina, pouco mantida, compatibilidade incerta | Rejeitada |
| B. Agentes como funções no plugin usando o SDK `openai` já instalado, saída estruturada com Pydantic, cada agente uma `@task` mapeada | Zero dependência nova; mesmo padrão "agente = task"; mock trivial; perde o decorator pronto | **Escolhida [call]** |
| C. Reaproveitar o LangGraph da API no Airflow | Reuso de conceito, mas acopla os dois deployables, que hoje só compartilham o Postgres | Rejeitada |

## Decisões de como

- **Auth do Airflow 3 [call]:** `FabAuthManager` (provider `fab`), para manter `airflow users create` e usuário/senha do `.env`. A API passa a obter JWT em `POST /auth/token` e chamar `/api/v2`.
- **Asset [call]:** `Asset(name="rag_indexed_documents")`; o nome fica como constante em `rag_pipeline/config.py` (sem importar `airflow`). Payload no `extra`: `{"documents": [{"tenant_id", "doc_id"}], "mock": bool}`.
- **Critério de revisão humana [call]:** `review.contains_pii or review.confidence < 0.6`. Mock: PII = regex de e-mail ou CPF; confiança fixa 0.9.
- **Timeout HITL [call]:** 24 h, default "Descartar".
- **Modelo [call]:** `ENRICHMENT_MODEL`, default `gpt-4o-mini` (mesmo default do `llm_model` da API). Texto enviado aos agentes limitado a 12.000 caracteres (`ENRICHMENT_MAX_CHARS`).

## Deixado para quem implementa

Textos exatos dos prompts de sistema, formatação do corpo do HITL, nomes de variáveis locais.

## Entrega

Dois planos, executados em ordem e cada um com `make ci` verde e E2E passando:
1. `docs/superpowers/plans/2026-12-12-airflow3-migration.md`
2. `docs/superpowers/plans/2026-12-12-multiagent-enrichment.md`
