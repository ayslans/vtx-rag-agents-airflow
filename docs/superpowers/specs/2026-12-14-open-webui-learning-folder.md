# Spec: Open WebUI como chat e pasta de aprendizado configurável

Pedido do usuário em 2026-12-14, com duas decisões tomadas na conversa.

## Decisões

1. **Base:** a v0.2.0 (pasta `conhecimento/`, DAG `rag_knowledge_folder_sync`, Ollama, loop de avaliação no LangGraph), hoje só no clone `~/vtx-rag-agents-airflow` do WSL sem commit, entra no repositório antes de tudo. A pasta de aprendizado é a pasta `conhecimento/` da v0.2.0, tornada configurável.
2. **Tenant no chat:** um modelo por tenant. `GET /v1/models` lista `vtx-rag:<tenant>` para o tenant padrão e para cada subpasta da pasta de aprendizado; o usuário escolhe a base de documentos no seletor de modelo do Open WebUI.

## Requisitos (texto do usuário, condensado)

### Open WebUI
- Serviço `ghcr.io/open-webui/open-webui:main` no `docker-compose.yml`, na mesma rede dos serviços do projeto.
- Comunica com o backend pela interface compatível com OpenAI (`OPENAI_API_BASE_URL`, `OPENAI_API_KEY` interna).
- Adapter no backend: `GET /v1/models` (o pipeline como modelo selecionável) e `POST /v1/chat/completions` (aciona o pipeline; suporta `stream: true` via SSE e resposta síncrona).
- Dados do Open WebUI em volume nomeado `open-webui-data`.

### Pasta de aprendizado
- Variável no `.env.example` para o caminho no host (ex.: `LEARNING_FILES_DIR`), montada por bind mount no container de ingestão.
- O pipeline lê o caminho interno de configuração centralizada, sem caminho fixo no código.
- Validação no serviço de ingestão: pasta existe, é legível; log claro se vazia ou inacessível.
- Opcional: disparar a releitura da pasta por endpoint HTTP ou comando CLI simples.

### Restrições
- Código enxuto, sem abstrações desnecessárias; caminhos compatíveis com Linux/WSL2.
- Não quebrar endpoints e fluxos existentes.

### Entregáveis
`docker-compose.yml`, `.env.example`, adapter `/v1/models` e `/v1/chat/completions`, ingestão lendo o caminho configurável, atualização breve do `README.md`.
