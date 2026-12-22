# Base de Conhecimento Local - VTX

Este repositorio opera com um agente autonomo conectado a uma LLM local via Ollama.
Qualquer arquivo PDF, Markdown, TXT, CSV ou JSON salvo na pasta conhecimento/ e
detectado automaticamente pela DAG rag_knowledge_folder_sync, deduplicado por SHA-256
e indexado no PostgreSQL (pgvector) com busca hibrida HNSW + GIN (RRF).

Regras operacionais internas:
- SLA de sincronizacao automatica da pasta conhecimento/: a cada 5 minutos.
- Arquivos removidos da pasta conhecimento/ tambem sao removidos do indice vetorial.
- Subpastas definem automaticamente o tenant_id aplicado no Row-Level Security (RLS).
