import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.sdk import Param, dag, get_current_context, task

from rag_pipeline.config import PipelineConfig
from rag_pipeline.maintenance import CheckpointPruner

logger = logging.getLogger(__name__)


@dag(
    dag_id="rag_agent_memory_pruning",
    description="Prune expired LangGraph threads, compact active checkpoints, and vacuum agent_memory.",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["maintenance", "langgraph", "postgres", "vtx"],
    params={
        "retention_days": Param(
            30, type="integer", minimum=0, description="Delete inactive threads older than N days."
        ),
        "keep_last_n": Param(
            10, type="integer", minimum=1, description="Keep last N checkpoints per active thread."
        ),
        "dry_run": Param(False, type="boolean", description="Preview candidate rows without deleting."),
        "run_vacuum": Param(True, type="boolean", description="Run VACUUM (ANALYZE) after deletions."),
    },
    default_args={
        "owner": "vtx-ai",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
)
def rag_agent_memory_pruning():
    @task.short_circuit
    def verify_checkpoint_tables() -> bool:
        cfg = PipelineConfig.from_env()
        exists = CheckpointPruner(cfg.rag_db_url).tables_exist()
        if not exists:
            logger.info("agent_memory checkpoint tables not initialized yet; skipping pruning.")
        return exists

    @task
    def ensure_pruning_index() -> str:
        cfg = PipelineConfig.from_env()
        index_name = CheckpointPruner(cfg.rag_db_url).ensure_pruning_index()
        logger.info("Verified functional pruning index: %s", index_name)
        return index_name

    @task
    def prune_checkpoints() -> dict[str, Any]:
        ctx = get_current_context()
        retention_days = int(ctx["params"]["retention_days"])
        keep_last_n = int(ctx["params"]["keep_last_n"])
        dry_run = bool(ctx["params"]["dry_run"])

        cfg = PipelineConfig.from_env()
        stats = CheckpointPruner(cfg.rag_db_url).prune(
            retention_days=retention_days,
            keep_last_n=keep_last_n,
            dry_run=dry_run,
        )
        result = stats.to_dict()
        logger.info("Checkpoint pruning result: %s", result)
        return result

    @task
    def vacuum_tables(stats: dict[str, Any]) -> dict[str, Any]:
        ctx = get_current_context()
        run_vacuum = bool(ctx["params"]["run_vacuum"])

        if stats["dry_run"] or not run_vacuum or stats["total_deleted"] == 0:
            logger.info(
                "Skipping VACUUM (dry_run=%s, run_vacuum=%s, deleted=%s).",
                stats["dry_run"],
                run_vacuum,
                stats["total_deleted"],
            )
            return {"vacuumed": False, "tables": []}

        cfg = PipelineConfig.from_env()
        tables = CheckpointPruner(cfg.rag_db_url).vacuum_analyze()
        logger.info("VACUUM (ANALYZE) completed for tables: %s", tables)
        return {"vacuumed": True, "tables": tables}

    @task
    def record_pruning_run(stats: dict[str, Any], vacuum_result: dict[str, Any]) -> None:
        run_id = get_current_context()["run_id"]
        CheckpointPruner(PipelineConfig.from_env().rag_db_url).record_run(run_id, stats, vacuum_result["vacuumed"])
        logger.info("Pruning run %s recorded", run_id)

    ready = verify_checkpoint_tables()
    indexed = ensure_pruning_index()
    pruning_stats = prune_checkpoints()
    vacuum_result = vacuum_tables(pruning_stats)
    ready >> indexed >> pruning_stats >> vacuum_result
    record_pruning_run(pruning_stats, vacuum_result)


rag_agent_memory_pruning()
