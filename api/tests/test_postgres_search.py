import json
from typing import Any

from infrastructure.postgres_search import AsyncPgHybridSearchRepository


class _FakeTx:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *args: Any) -> None:
        return None


class _FakeConn:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append((sql.strip(), args))
        return "SELECT 1"

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.calls.append((sql.strip(), args))
        return self._rows


class _FakeAcquire:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeConn:
        return self._conn

    async def __aexit__(self, *args: Any) -> None:
        return None


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    def acquire(self) -> _FakeAcquire:
        return _FakeAcquire(self._conn)


async def test_hybrid_search_sets_rls_tenant_before_query() -> None:
    fake_conn = _FakeConn(
        rows=[
            {
                "chunk_id": "11111111-1111-1111-1111-111111111111",
                "document_id": "22222222-2222-2222-2222-222222222222",
                "content": "Politica de isolamento multi-tenant via RLS.",
                "metadata": json.dumps({"filename": "arquitetura_rag.pdf", "page": 2}),
                "rrf_score": 0.032786,
            }
        ]
    )
    repo = AsyncPgHybridSearchRepository(pool=_FakePool(fake_conn))  # type: ignore[arg-type]

    results = await repo.hybrid_search(
        tenant_id="tenant_alpha",
        query_text="isolamento RLS",
        query_embedding=[0.5, -0.5],
        match_count=3,
    )

    assert len(fake_conn.calls) == 2
    rls_sql, rls_args = fake_conn.calls[0]
    search_sql, search_args = fake_conn.calls[1]

    assert "set_config('app.current_tenant', $1, true)" in rls_sql
    assert rls_args == ("tenant_alpha",)
    assert "hybrid_search_chunks" in search_sql
    assert search_args == ("isolamento RLS", "[0.50000000,-0.50000000]", 3)

    assert len(results) == 1
    assert results[0].metadata == {"filename": "arquitetura_rag.pdf", "page": 2}
    assert results[0].rrf_score == 0.032786
