from typing import Any

from rag_pipeline.maintenance import PRUNING_INDEX_NAME, TARGET_TABLES, CheckpointPruner


class _FakeCursor:
    def __init__(self, fetch_values: list[tuple[Any, ...]], rowcounts: list[int]) -> None:
        self._fetch_values = list(fetch_values)
        self._rowcounts = list(rowcounts)
        self.executed_sql: list[str] = []
        self.rowcount: int = 0

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        self.executed_sql.append(sql.strip())
        if self._rowcounts:
            self.rowcount = self._rowcounts.pop(0)

    def fetchone(self) -> tuple[Any, ...]:
        return self._fetch_values.pop(0)


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.autocommit = False
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def __enter__(self) -> "_FakeConn":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


def test_ensure_pruning_index_uses_autocommit_and_concurrently() -> None:
    cursor = _FakeCursor(fetch_values=[], rowcounts=[])
    conn = _FakeConn(cursor)
    pruner = CheckpointPruner("postgresql://test", connect_fn=lambda _: conn)

    index_name = pruner.ensure_pruning_index()

    assert conn.autocommit is True
    assert index_name == PRUNING_INDEX_NAME
    assert len(cursor.executed_sql) == 3
    assert "IMMUTABLE" in cursor.executed_sql[0]
    assert "OWNER TO vtx_app" in cursor.executed_sql[1]
    assert f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {PRUNING_INDEX_NAME}" in cursor.executed_sql[2]


def test_prune_dry_run_rolls_back_and_does_not_delete() -> None:
    cursor = _FakeCursor(fetch_values=[(5,), (12,)], rowcounts=[])
    conn = _FakeConn(cursor)
    pruner = CheckpointPruner("postgresql://test", connect_fn=lambda _: conn)

    stats = pruner.prune(retention_days=30, keep_last_n=5, dry_run=True)

    assert stats.dry_run is True
    assert stats.expired_threads_checkpoints == 5
    assert stats.compacted_checkpoints == 12
    assert conn.rolled_back is True
    assert conn.committed is False
    assert all("DELETE FROM" not in sql for sql in cursor.executed_sql)
    assert all("agent_memory.extract_checkpoint_ts" in sql for sql in cursor.executed_sql)


def test_prune_executes_deletes_and_orphan_blob_cleanup() -> None:
    cursor = _FakeCursor(fetch_values=[], rowcounts=[4, 3, 2, 6, 5, 1])
    conn = _FakeConn(cursor)
    pruner = CheckpointPruner("postgresql://test", connect_fn=lambda _: conn)

    stats = pruner.prune(retention_days=14, keep_last_n=3, dry_run=False)

    assert stats.dry_run is False
    assert stats.expired_threads_checkpoints == 2
    assert stats.compacted_checkpoints == 5
    assert stats.deleted_writes == 10
    assert stats.deleted_blobs == 4
    assert stats.total_deleted == 21
    assert conn.committed is True
    assert any("agent_memory.extract_checkpoint_ts" in sql for sql in cursor.executed_sql)
    assert any("channel_versions" in sql for sql in cursor.executed_sql)


def test_vacuum_analyze_uses_autocommit_for_all_checkpoint_tables() -> None:
    cursor = _FakeCursor(fetch_values=[], rowcounts=[])
    conn = _FakeConn(cursor)
    pruner = CheckpointPruner("postgresql://test", connect_fn=lambda _: conn)

    tables = pruner.vacuum_analyze()

    assert conn.autocommit is True
    assert tables == list(TARGET_TABLES)
    assert len(cursor.executed_sql) == len(TARGET_TABLES)
    assert all(sql.startswith("VACUUM (ANALYZE) agent_memory.") for sql in cursor.executed_sql)
