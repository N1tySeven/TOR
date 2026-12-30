"""One-time / incremental Airflow DAG to ingest existing raw_egp RSS projects into Artifact v2."""
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

START = pendulum.datetime(2026, 12, 30, tz="Asia/Bangkok")

with DAG(
    dag_id="rss_backfill_ingest_pipeline",
    description="Ingest already-scraped raw_egp v3 projects into MinIO/SILO using Artifact v2 (separate from scheduled rss_pipeline)",
    schedule=None,
    start_date=START,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0, "execution_timeout": timedelta(hours=6)},
    params={
        "fiscal_year": Param("", type="string", pattern=r"^$|^[0-9]{4}$"),
        "batch_size": Param(500, type="integer", minimum=1, maximum=5000),
        "max_workers": Param(4, type="integer", minimum=1, maximum=16),
        "target_bucket": Param(
            "egp-rss-backfill-v2",
            type="string",
            pattern=r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$",
        ),
        "verify_sample": Param(50, type="integer", minimum=0, maximum=5000),
    },
    tags=["rss-backfill", "artifact-v2", "one-time-ingest"],
) as rss_backfill_ingest_pipeline:
    env = {
        "RSS_BACKFILL_FISCAL_YEAR": "{{ params.fiscal_year }}",
        "RSS_BACKFILL_BATCH_SIZE": "{{ params.batch_size }}",
        "RSS_BACKFILL_MAX_WORKERS": "{{ params.max_workers }}",
        "RSS_BACKFILL_BUCKET": "{{ params.target_bucket }}",
        "RSS_BACKFILL_VERIFY_SAMPLE": "{{ params.verify_sample }}",
        "RSS_BACKFILL_RUN_ID": "{{ dag.dag_id }}:{{ run_id }}",
    }

    scan = BashOperator(
        task_id="scan_raw_egp",
        bash_command="/home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/rss_backfill_ingest.py scan",
        env=env,
        append_env=True,
        do_xcom_push=False,
    )
    publish = BashOperator(
        task_id="publish_artifact_v2",
        bash_command="/home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/rss_backfill_ingest.py publish",
        env=env,
        append_env=True,
        do_xcom_push=False,
    )
    verify = BashOperator(
        task_id="verify_batch",
        bash_command="/home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/rss_backfill_ingest.py verify",
        env=env,
        append_env=True,
        do_xcom_push=False,
    )

    scan >> publish >> verify
