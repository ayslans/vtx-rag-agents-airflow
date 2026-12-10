# vtx-rag-agents-airflow

Production-grade architecture separating offline resilient ingestion (Apache Airflow) from online low-latency agentic inference (FastAPI + PostgreSQL/pgvector).

## Architecture
- **Offline Pipeline:** Apache Airflow (TaskFlow API, SHA-256 deduplication, batch embeddings).
- **Unified Data Layer:** PostgreSQL + `pgvector` (Hybrid Search HNSW + GIN/RRF, RLS, Agent Checkpoints) + MinIO.
- **Online Serving:** FastAPI (Async, SSE Streaming, Clean Architecture).
