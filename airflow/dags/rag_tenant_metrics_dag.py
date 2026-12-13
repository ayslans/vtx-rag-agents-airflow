from datetime import UTC, datetime

from airflow.sdk import Asset, AssetOrTimeSchedule, CronTriggerTimetable
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.constants import ExecutionMode

from rag_pipeline.config import CURATED_DOCUMENTS_ASSET, INDEXED_DOCUMENTS_ASSET

DBT_PROJECT_DIR = "/opt/airflow/dbt/rag_metrics"

# Metricas diarias as 04:00 UTC e a cada ingestao/curadoria; eventos se fundem com max_active_runs=1.
rag_tenant_metrics = DbtDag(
    dag_id="rag_tenant_metrics",
    project_config=ProjectConfig(DBT_PROJECT_DIR),
    profile_config=ProfileConfig(
        profile_name="rag_metrics",
        target_name="airflow",
        profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml",
    ),
    # dbt num venv isolado: suas dependencias nao disputam as constraints do Airflow.
    execution_config=ExecutionConfig(execution_mode=ExecutionMode.LOCAL, dbt_executable_path="/opt/dbt-venv/bin/dbt"),
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("0 4 * * *", timezone="UTC"),
        assets=(Asset(name=INDEXED_DOCUMENTS_ASSET) | Asset(name=CURATED_DOCUMENTS_ASSET)),
    ),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"owner": "vtx-ai", "retries": 1},
    tags=["rag", "dbt", "metrics", "vtx"],
)
