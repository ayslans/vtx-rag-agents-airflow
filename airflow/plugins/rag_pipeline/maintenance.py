from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

PRUNING_INDEX_NAME = "idx_vtx_checkpoints_thread_ns_ts_desc"

TARGET_TABLES = (
    "agent_memory.checkpoints",
    "agent_memory.checkpoint_blobs",
    "agent_memory.checkpoint_writes",
)


@dataclass(frozen=True)
class PruningStats:
    dry_run: bool
    expired_threads_checkpoints: int
    compacted_checkpoints: int
    deleted_writes: int
    deleted_blobs: int

    @property
    def total_deleted(self) -> int:
        return (
            self.expired_threads_checkpoints
            + self.compacted_checkpoints
            + self.deleted_writes
            + self.deleted_blobs
        )

    def to_dict(self) -> dict[str, int | bool]:
        data = asdict(self)
        data["total_deleted"] = self.total_deleted
        return data


class CheckpointPruner:
    def __init__(self, db_url: str, connect_fn: Callable[[str], Any] | None = None) -> None:
        self._db_url = db_url
        self._connect_fn = connect_fn

    def _connect(self) -> Any:
        if self._connect_fn is not None:
            return self._connect_fn(self._db_url)
        import psycopg2

        return psycopg2.connect(self._db_url)

    def tables_exist(self) -> bool:
        conn = self._connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        to_regclass('agent_memory.checkpoints') IS NOT NULL
                        AND to_regclass('agent_memory.checkpoint_blobs') IS NOT NULL
                        AND to_regclass('agent_memory.checkpoint_writes') IS NOT NULL
                    """
                )
                row = cur.fetchone()
                return bool(row and row[0])
        finally:
            conn.close()

    def record_run(self, run_id: str, stats: dict, vacuumed: bool) -> None:
        conn = self._connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO memory_pruning_runs (
                        run_id, dry_run, expired_threads_checkpoints, compacted_checkpoints,
                        deleted_writes, deleted_blobs, total_deleted, vacuumed
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id) DO NOTHING
                    """,
                    (
                        run_id,
                        stats["dry_run"],
                        stats["expired_threads_checkpoints"],
                        stats["compacted_checkpoints"],
                        stats["deleted_writes"],
                        stats["deleted_blobs"],
                        stats["total_deleted"],
                        vacuumed,
                    ),
                )
        finally:
            conn.close()

    def ensure_pruning_index(self) -> str:
        conn = self._connect()
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    CREATE OR REPLACE FUNCTION agent_memory.extract_checkpoint_ts(cp JSONB)
                    RETURNS TIMESTAMPTZ
                    LANGUAGE sql
                    IMMUTABLE
                    STRICT
                    PARALLEL SAFE
                    AS $$ SELECT (cp->>'ts')::timestamptz; $$
                    """
                )
                cur.execute("ALTER FUNCTION agent_memory.extract_checkpoint_ts(JSONB) OWNER TO vtx_app")
                cur.execute(
                    f"""
                    CREATE INDEX CONCURRENTLY IF NOT EXISTS {PRUNING_INDEX_NAME}
                    ON agent_memory.checkpoints (
                        thread_id,
                        checkpoint_ns,
                        agent_memory.extract_checkpoint_ts(checkpoint) DESC,
                        checkpoint_id DESC
                    )
                    """
                )
            return PRUNING_INDEX_NAME
        finally:
            conn.close()

    def prune(
        self,
        retention_days: int = 30,
        keep_last_n: int = 10,
        dry_run: bool = False,
    ) -> PruningStats:
        if retention_days < 0:
            raise ValueError("retention_days must be >= 0")
        if keep_last_n < 1:
            raise ValueError("keep_last_n must be >= 1")

        conn = self._connect()
        try:
            with conn.cursor() as cur:
                if dry_run:
                    stats = self._preview_counts(cur, retention_days, keep_last_n)
                    conn.rollback()
                    return stats

                stats = self._execute_deletes(cur, retention_days, keep_last_n)
            conn.commit()
            return stats
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def vacuum_analyze(self) -> list[str]:
        conn = self._connect()
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                for table in TARGET_TABLES:
                    cur.execute(f"VACUUM (ANALYZE) {table}")
            return list(TARGET_TABLES)
        finally:
            conn.close()

    @staticmethod
    def _preview_counts(cur: Any, retention_days: int, keep_last_n: int) -> PruningStats:
        cur.execute(
            """
            WITH expired_threads AS (
                SELECT thread_id, checkpoint_ns
                FROM agent_memory.checkpoints
                GROUP BY thread_id, checkpoint_ns
                HAVING MAX(agent_memory.extract_checkpoint_ts(checkpoint))
                    < NOW() - make_interval(days => %s)
            )
            SELECT COUNT(*)
            FROM agent_memory.checkpoints c
            JOIN expired_threads e
              ON e.thread_id = c.thread_id AND e.checkpoint_ns = c.checkpoint_ns
            """,
            (retention_days,),
        )
        expired_checkpoints = int(cur.fetchone()[0])

        cur.execute(
            """
            WITH expired_threads AS (
                SELECT thread_id, checkpoint_ns
                FROM agent_memory.checkpoints
                GROUP BY thread_id, checkpoint_ns
                HAVING MAX(agent_memory.extract_checkpoint_ts(checkpoint))
                    < NOW() - make_interval(days => %s)
            ),
            ranked AS (
                SELECT
                    c.thread_id,
                    c.checkpoint_ns,
                    c.checkpoint_id,
                    ROW_NUMBER() OVER (
                        PARTITION BY c.thread_id, c.checkpoint_ns
                        ORDER BY agent_memory.extract_checkpoint_ts(c.checkpoint) DESC,
                                 c.checkpoint_id DESC
                    ) AS rn
                FROM agent_memory.checkpoints c
                WHERE NOT EXISTS (
                    SELECT 1 FROM expired_threads e
                    WHERE e.thread_id = c.thread_id AND e.checkpoint_ns = c.checkpoint_ns
                )
            )
            SELECT COUNT(*) FROM ranked WHERE rn > %s
            """,
            (retention_days, keep_last_n),
        )
        compacted_checkpoints = int(cur.fetchone()[0])

        return PruningStats(
            dry_run=True,
            expired_threads_checkpoints=expired_checkpoints,
            compacted_checkpoints=compacted_checkpoints,
            deleted_writes=0,
            deleted_blobs=0,
        )

    @staticmethod
    def _execute_deletes(cur: Any, retention_days: int, keep_last_n: int) -> PruningStats:
        cur.execute(
            """
            WITH expired_threads AS (
                SELECT thread_id, checkpoint_ns
                FROM agent_memory.checkpoints
                GROUP BY thread_id, checkpoint_ns
                HAVING MAX(agent_memory.extract_checkpoint_ts(checkpoint))
                    < NOW() - make_interval(days => %s)
            )
            DELETE FROM agent_memory.checkpoint_writes w
            USING expired_threads e
            WHERE w.thread_id = e.thread_id AND w.checkpoint_ns = e.checkpoint_ns
            """,
            (retention_days,),
        )
        deleted_writes = cur.rowcount

        cur.execute(
            """
            WITH expired_threads AS (
                SELECT thread_id, checkpoint_ns
                FROM agent_memory.checkpoints
                GROUP BY thread_id, checkpoint_ns
                HAVING MAX(agent_memory.extract_checkpoint_ts(checkpoint))
                    < NOW() - make_interval(days => %s)
            )
            DELETE FROM agent_memory.checkpoint_blobs b
            USING expired_threads e
            WHERE b.thread_id = e.thread_id AND b.checkpoint_ns = e.checkpoint_ns
            """,
            (retention_days,),
        )
        deleted_blobs = cur.rowcount

        cur.execute(
            """
            WITH expired_threads AS (
                SELECT thread_id, checkpoint_ns
                FROM agent_memory.checkpoints
                GROUP BY thread_id, checkpoint_ns
                HAVING MAX(agent_memory.extract_checkpoint_ts(checkpoint))
                    < NOW() - make_interval(days => %s)
            )
            DELETE FROM agent_memory.checkpoints c
            USING expired_threads e
            WHERE c.thread_id = e.thread_id AND c.checkpoint_ns = e.checkpoint_ns
            """,
            (retention_days,),
        )
        expired_checkpoints = cur.rowcount

        cur.execute(
            """
            WITH ranked AS (
                SELECT
                    thread_id,
                    checkpoint_ns,
                    checkpoint_id,
                    ROW_NUMBER() OVER (
                        PARTITION BY thread_id, checkpoint_ns
                        ORDER BY agent_memory.extract_checkpoint_ts(checkpoint) DESC,
                                 checkpoint_id DESC
                    ) AS rn
                FROM agent_memory.checkpoints
            ),
            stale AS (
                SELECT thread_id, checkpoint_ns, checkpoint_id
                FROM ranked
                WHERE rn > %s
            )
            DELETE FROM agent_memory.checkpoint_writes w
            USING stale s
            WHERE w.thread_id = s.thread_id
              AND w.checkpoint_ns = s.checkpoint_ns
              AND w.checkpoint_id = s.checkpoint_id
            """,
            (keep_last_n,),
        )
        deleted_writes += cur.rowcount

        cur.execute(
            """
            WITH ranked AS (
                SELECT
                    thread_id,
                    checkpoint_ns,
                    checkpoint_id,
                    ROW_NUMBER() OVER (
                        PARTITION BY thread_id, checkpoint_ns
                        ORDER BY agent_memory.extract_checkpoint_ts(checkpoint) DESC,
                                 checkpoint_id DESC
                    ) AS rn
                FROM agent_memory.checkpoints
            ),
            stale AS (
                SELECT thread_id, checkpoint_ns, checkpoint_id
                FROM ranked
                WHERE rn > %s
            )
            DELETE FROM agent_memory.checkpoints c
            USING stale s
            WHERE c.thread_id = s.thread_id
              AND c.checkpoint_ns = s.checkpoint_ns
              AND c.checkpoint_id = s.checkpoint_id
            """,
            (keep_last_n,),
        )
        compacted_checkpoints = cur.rowcount

        cur.execute(
            """
            DELETE FROM agent_memory.checkpoint_blobs b
            WHERE NOT EXISTS (
                SELECT 1
                FROM agent_memory.checkpoints c,
                     LATERAL jsonb_each_text(COALESCE(c.checkpoint->'channel_versions', '{}'::jsonb))
                         AS cv(channel, version)
                WHERE c.thread_id = b.thread_id
                  AND c.checkpoint_ns = b.checkpoint_ns
                  AND cv.channel = b.channel
                  AND cv.version = b.version
            )
            """
        )
        deleted_blobs += cur.rowcount

        return PruningStats(
            dry_run=False,
            expired_threads_checkpoints=expired_checkpoints,
            compacted_checkpoints=compacted_checkpoints,
            deleted_writes=deleted_writes,
            deleted_blobs=deleted_blobs,
        )
