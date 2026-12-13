import json
import os
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import httpx
import psycopg

ROOT_DIR = Path(__file__).resolve().parent.parent


def load_env(env_path: Path) -> dict[str, str]:
    env = dict(os.environ)
    if env_path.exists():
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env.setdefault(key.strip(), value.strip().strip('"').strip("'"))
    return env


def log_step(title: str) -> None:
    print(f"\n==> {title}")


def log_pass(detail: str) -> None:
    print(f"  [PASS] {detail}")


def wait_for_api_health(client: httpx.Client, api_url: str, timeout: int = 45) -> dict:
    deadline = time.monotonic() + timeout
    last_error = "timeout"
    while time.monotonic() < deadline:
        try:
            resp = client.get(f"{api_url}/health", timeout=5.0)
            if resp.status_code == 200:
                return resp.json()
            last_error = f"HTTP {resp.status_code}: {resp.text}"
        except httpx.HTTPError as exc:
            last_error = str(exc)
        time.sleep(1.5)
    raise RuntimeError(f"API did not become healthy within {timeout}s ({last_error})")


def get_airflow_token(client: httpx.Client, airflow_url: str, user: str, password: str) -> str:
    resp = client.post(f"{airflow_url}/auth/token", json={"username": user, "password": password}, timeout=15.0)
    resp.raise_for_status()
    return resp.json()["access_token"]


def unpause_dag(client: httpx.Client, airflow_url: str, headers: dict[str, str], dag_id: str) -> None:
    resp = client.patch(f"{airflow_url}/api/v2/dags/{dag_id}", json={"is_paused": False}, headers=headers, timeout=15.0)
    resp.raise_for_status()


def wait_for_dag_run(
    client: httpx.Client,
    airflow_url: str,
    headers: dict[str, str],
    dag_id: str,
    dag_run_id: str,
    timeout: int = 120,
) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(
            f"{airflow_url}/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            headers=headers,
            timeout=15.0,
        )
        resp.raise_for_status()
        data = resp.json()
        state = data.get("state")
        if state == "success":
            return data
        if state in {"failed", "upstream_failed"}:
            raise RuntimeError(f"DAG '{dag_id}' run '{dag_run_id}' ended in state='{state}'")
        time.sleep(2.0)
    raise TimeoutError(f"DAG '{dag_id}' run '{dag_run_id}' timed out after {timeout}s")

def count_pending_reviews(client: httpx.Client, airflow_url: str, headers: dict[str, str]) -> int:
    # O HITLOperator fica deferred enquanto aguarda resposta humana.
    resp = client.get(
        f"{airflow_url}/api/v2/dags/rag_document_curation/dagRuns/~/taskInstances",
        params={"state": "deferred", "limit": 100},
        headers=headers,
        timeout=15.0,
    )
    resp.raise_for_status()
    return sum(1 for ti in resp.json()["task_instances"] if ti["task_id"] == "human_review")


def check_tenant_metrics(
    client: httpx.Client, airflow_url: str, headers: dict[str, str], admin_dsn: str, bi_dsn: str
) -> str:
    unpause_dag(client, airflow_url, headers, "rag_tenant_metrics")
    resp = client.post(
        f"{airflow_url}/api/v2/dags/rag_tenant_metrics/dagRuns",
        json={"logical_date": None},
        headers=headers,
        timeout=15.0,
    )
    resp.raise_for_status()
    run_id = resp.json()["dag_run_id"]
    # max_active_runs=1: a run fica na fila atras de uma disparada por Asset; dbt leva ~1 min.
    wait_for_dag_run(client, airflow_url, headers, "rag_tenant_metrics", run_id, timeout=600)

    with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT DISTINCT tenant_id FROM analytics.tenant_document_metrics_daily "
            "WHERE tenant_id IN ('tenant_alpha', 'tenant_beta')"
        )
        tenants = {row[0] for row in cur.fetchall()}
    assert tenants == {"tenant_alpha", "tenant_beta"}, f"Missing tenant metrics: {tenants}"

    with psycopg.connect(bi_dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM analytics.tenant_document_metrics_daily")
        assert int(cur.fetchone()[0]) > 0, "vtx_bi read zero rows from analytics"
        try:
            cur.execute("SELECT 1 FROM public.documents LIMIT 1")
        except psycopg.errors.InsufficientPrivilege:
            pass
        else:
            raise AssertionError("vtx_bi read public.documents; BI role must only see analytics")
    return run_id


def send_sse_chat(
    client: httpx.Client,
    api_url: str,
    tenant_id: str,
    message: str,
    thread_id: str,
) -> tuple[list[str], str]:
    events: list[str] = []
    tokens: list[str] = []
    current_event = ""

    with client.stream(
        "POST",
        f"{api_url}/v1/agent/chat",
        headers={"X-Tenant-ID": tenant_id},
        json={"message": message, "thread_id": thread_id, "top_k": 3},
        timeout=30.0,
    ) as resp:
        resp.raise_for_status()
        content_type = resp.headers.get("content-type", "")
        assert content_type.startswith("text/event-stream"), f"Unexpected content-type: {content_type}"
        for line in resp.iter_lines():
            if line.startswith("event:"):
                current_event = line.split(":", 1)[1].strip()
                events.append(current_event)
            elif line.startswith("data:") and current_event == "token":
                payload = json.loads(line.split(":", 1)[1].strip())
                tokens.append(str(payload.get("content", "")))

    return events, "".join(tokens).strip()


def run_e2e() -> None:
    env = load_env(ROOT_DIR / ".env")
    openai_key = env.get("OPENAI_API_KEY", "")
    if not openai_key or openai_key.startswith("sk-proj-replace"):
        raise RuntimeError("E2E exige OPENAI_API_KEY real no .env: pipeline e API nao tem mais modo mock")
    api_port = env.get("API_PORT", "8200")
    airflow_port = env.get("AIRFLOW_PORT", "8080")
    pg_host = env.get("POSTGRES_HOST", "127.0.0.1")
    pg_port = env.get("POSTGRES_PORT", "5632")
    pg_db = env.get("POSTGRES_DB", "vtx_rag")
    pg_admin_user = env.get("POSTGRES_USER", "vtx_admin")
    pg_admin_pass = env.get("POSTGRES_PASSWORD", "vtx_secret_change_me")

    api_url = f"http://127.0.0.1:{api_port}"
    airflow_url = f"http://127.0.0.1:{airflow_port}"
    airflow_user = env.get("AIRFLOW_WWW_USER", "admin")
    airflow_pass = env.get("AIRFLOW_WWW_PASSWORD", "admin")
    admin_dsn = f"postgresql://{pg_admin_user}:{pg_admin_pass}@{pg_host}:{pg_port}/{pg_db}"
    app_dsn = f"postgresql://vtx_app:vtx_app_secret@{pg_host}:{pg_port}/{pg_db}"
    bi_password = env.get("VTX_BI_PASSWORD", "").strip("\r").strip()
    if not bi_password:
        raise RuntimeError("E2E exige VTX_BI_PASSWORD no .env (rode make env)")
    bi_dsn = f"postgresql://vtx_bi:{bi_password}@{pg_host}:{pg_port}/{pg_db}"

    thread_id = f"e2e-{uuid4().hex[:8]}"
    scoped_thread = f"tenant_alpha:{thread_id}"

    with httpx.Client() as client:
        # 1. Healthcheck
        log_step("1/9 Validating FastAPI health & checkpointer")
        health = wait_for_api_health(client, api_url)
        assert health.get("status") == "ok", f"Unexpected health: {health}"
        assert health.get("checkpointer") == "postgres", f"Expected postgres checkpointer: {health}"
        log_pass(f"API healthy at {api_url}")

        # 2. Seed MinIO
        log_step("2/9 Seeding multi-tenant sample files into MinIO")
        seed_script = (ROOT_DIR / "scripts" / "seed_minio_samples.py").read_bytes()
        subprocess.run(
            ["docker", "compose", "exec", "-T", "airflow-scheduler", "python", "-"],
            cwd=ROOT_DIR,
            input=seed_script,
            check=True,
        )
        log_pass("Sample PDF (tenant_alpha) and Markdown (tenant_beta) uploaded to MinIO")

        # 3. Airflow Ingestion + SHA-256 Deduplication
        log_step("3/9 Running Airflow ingestion DAG & validating SHA-256 deduplication")
        token = get_airflow_token(client, airflow_url, airflow_user, airflow_pass)
        airflow_headers = {"Authorization": f"Bearer {token}"}
        unpause_dag(client, airflow_url, airflow_headers, "rag_document_ingestion")

        trig_1 = client.post(f"{api_url}/v1/ingestion/trigger", headers={"X-Tenant-ID": "all"}, timeout=15.0)
        trig_1.raise_for_status()
        run_1_id = trig_1.json()["dag_run_id"]
        wait_for_dag_run(client, airflow_url, airflow_headers, "rag_document_ingestion", run_1_id)

        with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM documents WHERE tenant_id IN ('tenant_alpha', 'tenant_beta')")
            docs_after_first = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM document_chunks WHERE tenant_id IN ('tenant_alpha', 'tenant_beta')")
            chunks_after_first = int(cur.fetchone()[0])
            cur.execute("SELECT id FROM documents WHERE status = 'indexed'")
            indexed_ids = [row[0] for row in cur.fetchall()]
        indexed_after_first = len(indexed_ids)
        assert indexed_after_first > 0, "No indexed documents after run 1; curation check would pass vacuously"

        assert docs_after_first >= 2, f"Expected >= 2 documents, got {docs_after_first}"
        assert chunks_after_first >= 3, f"Expected >= 3 chunks, got {chunks_after_first}"
        log_pass(f"Run 1 succeeded ({run_1_id}): {docs_after_first} docs, {chunks_after_first} chunks")

        trig_2 = client.post(f"{api_url}/v1/ingestion/trigger", headers={"X-Tenant-ID": "all"}, timeout=15.0)
        trig_2.raise_for_status()
        run_2_id = trig_2.json()["dag_run_id"]
        wait_for_dag_run(client, airflow_url, airflow_headers, "rag_document_ingestion", run_2_id)

        with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM documents WHERE tenant_id IN ('tenant_alpha', 'tenant_beta')")
            docs_after_second = int(cur.fetchone()[0])
            cur.execute("SELECT COUNT(*) FROM document_chunks WHERE tenant_id IN ('tenant_alpha', 'tenant_beta')")
            chunks_after_second = int(cur.fetchone()[0])

        assert docs_after_second == docs_after_first, "SHA-256 deduplication failed on documents"
        assert chunks_after_second == chunks_after_first, "SHA-256 deduplication failed on chunks"
        log_pass(f"Run 2 deduplicated cleanly ({run_2_id}): counts unchanged")

        # 4. Hybrid Search + RLS Enforcement
        log_step("4/9 Validating Hybrid Search (RRF) & strict RLS multi-tenant isolation")
        missing_hdr = client.post(f"{api_url}/v1/search", json={"query": "HNSW", "top_k": 3}, timeout=15.0)
        assert missing_hdr.status_code == 400, f"Expected 400 without X-Tenant-ID, got {missing_hdr.status_code}"

        alpha_resp = client.post(
            f"{api_url}/v1/search",
            headers={"X-Tenant-ID": "tenant_alpha"},
            json={"query": "Airflow SHA-256 HNSW", "top_k": 5},
            timeout=15.0,
        )
        alpha_resp.raise_for_status()
        alpha_hits = alpha_resp.json()["hits"]
        assert alpha_hits, "Expected hits for tenant_alpha"
        assert all(h["metadata"].get("filename") == "arquitetura_rag.pdf" for h in alpha_hits)

        cross_resp = client.post(
            f"{api_url}/v1/search",
            headers={"X-Tenant-ID": "tenant_alpha"},
            json={"query": "LGPD CPF mascarados", "top_k": 5},
            timeout=15.0,
        )
        cross_resp.raise_for_status()
        assert all("politica_lgpd" not in str(h) for h in cross_resp.json()["hits"])

        beta_resp = client.post(
            f"{api_url}/v1/search",
            headers={"X-Tenant-ID": "tenant_beta"},
            json={"query": "LGPD CPF mascarados", "top_k": 5},
            timeout=15.0,
        )
        beta_resp.raise_for_status()
        beta_hits = beta_resp.json()["hits"]
        assert beta_hits, "Expected hits for tenant_beta"
        assert all(h["metadata"].get("filename") == "politica_lgpd.md" for h in beta_hits)

        with psycopg.connect(app_dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM documents")
            unscoped_count = int(cur.fetchone()[0])
            assert unscoped_count == 0, f"RLS leak: vtx_app saw {unscoped_count} rows without app.current_tenant"
        log_pass("RLS enforced at HTTP and PostgreSQL (vtx_app) levels with zero cross-tenant leakage")

        # 5. LangGraph SSE Multi-turn Chat + Thread Isolation
        log_step(f"5/9 Running multi-turn LangGraph SSE chat (thread_id={thread_id})")
        ev1, txt1 = send_sse_chat(client, api_url, "tenant_alpha", "Como funciona o indice HNSW?", thread_id)
        assert "sources" in ev1 and "token" in ev1 and ev1[-1] == "done", f"Unexpected SSE turn 1: {ev1}"
        assert txt1, "Empty token stream on turn 1"

        ev2, txt2 = send_sse_chat(client, api_url, "tenant_alpha", "E o isolamento RLS?", thread_id)
        assert "sources" in ev2 and "token" in ev2 and ev2[-1] == "done", f"Unexpected SSE turn 2: {ev2}"
        assert txt2, "Empty token stream on turn 2"

        hist_alpha = client.get(
            f"{api_url}/v1/agent/threads/{thread_id}/history",
            headers={"X-Tenant-ID": "tenant_alpha"},
            timeout=15.0,
        )
        hist_alpha.raise_for_status()
        assert hist_alpha.json()["total_messages"] == 4, f"Expected 4 messages, got {hist_alpha.json()}"

        hist_beta = client.get(
            f"{api_url}/v1/agent/threads/{thread_id}/history",
            headers={"X-Tenant-ID": "tenant_beta"},
            timeout=15.0,
        )
        hist_beta.raise_for_status()
        assert hist_beta.json()["total_messages"] == 0, "Cross-tenant thread history leak detected"
        log_pass("Multi-turn SSE succeeded (4 messages persisted for tenant_alpha; 0 visible to tenant_beta)")

        # 6. Persistence Across Container Restart
        log_step("6/9 Restarting FastAPI container & validating PostgresSaver persistence")
        subprocess.run(["docker", "compose", "restart", "api"], cwd=ROOT_DIR, check=True)
        wait_for_api_health(client, api_url)

        hist_after_restart = client.get(
            f"{api_url}/v1/agent/threads/{thread_id}/history",
            headers={"X-Tenant-ID": "tenant_alpha"},
            timeout=15.0,
        )
        hist_after_restart.raise_for_status()
        assert hist_after_restart.json()["total_messages"] == 4, "Thread history lost after API restart"
        log_pass("Persisted LangGraph history survived `docker compose restart api` intact")

        # 7. Checkpoint Pruning DAG + Post-compaction Readability
        log_step("7/9 Running agent_memory pruning DAG & verifying post-compaction integrity")
        with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM agent_memory.checkpoints WHERE thread_id = %s",
                (scoped_thread,),
            )
            before_prune = int(cur.fetchone()[0])

        assert before_prune > 2, f"Expected > 2 checkpoints before pruning, got {before_prune}"

        token = get_airflow_token(client, airflow_url, airflow_user, airflow_pass)
        airflow_headers = {"Authorization": f"Bearer {token}"}
        unpause_dag(client, airflow_url, airflow_headers, "rag_agent_memory_pruning")
        prune_resp = client.post(
            f"{airflow_url}/api/v2/dags/rag_agent_memory_pruning/dagRuns",
            json={
                "logical_date": None,
                "conf": {
                    "retention_days": 30,
                    "keep_last_n": 2,
                    "dry_run": False,
                    "run_vacuum": True,
                }
            },
            headers=airflow_headers,
            timeout=15.0,
        )
        prune_resp.raise_for_status()
        prune_run_id = prune_resp.json()["dag_run_id"]
        wait_for_dag_run(client, airflow_url, airflow_headers, "rag_agent_memory_pruning", prune_run_id)

        with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM agent_memory.checkpoints WHERE thread_id = %s",
                (scoped_thread,),
            )
            after_prune = int(cur.fetchone()[0])

        assert after_prune == 2, f"Expected 2 checkpoints after compaction, got {after_prune}"

        hist_after_prune = client.get(
            f"{api_url}/v1/agent/threads/{thread_id}/history",
            headers={"X-Tenant-ID": "tenant_alpha"},
            timeout=15.0,
        )
        hist_after_prune.raise_for_status()
        assert hist_after_prune.json()["total_messages"] == 4, "History corrupted after blob pruning"
        log_pass(
            f"Pruning compacted checkpoints ({before_prune} -> {after_prune}) and preserved full thread history"
        )

        # 8. Multi-agent curation DAG (triggered by the ingestion Asset)
        log_step("8/9 Validating multi-agent curation")
        curation_url = f"{airflow_url}/api/v2/dags/rag_document_curation"
        dag_resp = client.get(curation_url, headers=airflow_headers, timeout=15.0)
        dag_resp.raise_for_status()
        assert dag_resp.json()["is_paused"] is False, "curation DAG is paused; Asset events would not trigger it"

        # Com LLM real o revisor pode sinalizar documentos (PII ou baixa confianca): eles param no HITL.
        deadline = time.monotonic() + 180
        curated = pending = 0
        while time.monotonic() < deadline:
            with psycopg.connect(admin_dsn) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM documents WHERE id = ANY(%s) AND metadata ? 'curation'", (indexed_ids,)
                )
                curated = int(cur.fetchone()[0])
            pending = count_pending_reviews(client, airflow_url, airflow_headers)
            if curated + pending >= indexed_after_first:
                break
            time.sleep(3.0)
        assert curated + pending >= indexed_after_first, (
            f"Expected {indexed_after_first} docs curated or awaiting review, got {curated} + {pending}"
        )
        log_pass(f"Curation DAG active: {curated} curated, {pending} awaiting human review")

        # 9. Tenant metrics (Cosmos + dbt) and read-only BI role
        log_step("9/9 Running rag_tenant_metrics (dbt via Cosmos) & validating vtx_bi access")
        token = get_airflow_token(client, airflow_url, airflow_user, airflow_pass)
        airflow_headers = {"Authorization": f"Bearer {token}"}
        metrics_run_id = check_tenant_metrics(client, airflow_url, airflow_headers, admin_dsn, bi_dsn)
        log_pass(f"Metrics run {metrics_run_id} succeeded; vtx_bi reads analytics and is denied public.documents")

    print("\nALL 9 E2E CHECKS PASSED!")


if __name__ == "__main__":
    try:
        run_e2e()
    except Exception as exc:
        print(f"\n[FAIL] E2E verification failed: {exc}", file=sys.stderr)
        sys.exit(1)
