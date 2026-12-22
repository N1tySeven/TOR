"""Three independent pipelines; schedules are opt-in in the isolated E2E lab."""
import os
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator

enabled = os.getenv("SPLIT_ENABLE_SCHEDULES") == "true"
START = pendulum.datetime(2026, 12, 22, tz="Asia/Bangkok")


def define(dag_id, cron, stages, timeout_hours=2):
    dag = DAG(
        dag_id=dag_id,
        description=f"Independent MinIO handoff; planned ICT schedule: {cron}",
        schedule=cron if enabled else None,
        start_date=START,
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        default_args={"retries": 0, "execution_timeout": timedelta(hours=timeout_hours)},
        params={
            "mode": Param("live" if enabled else "fixture", enum=["fixture", "live"]),
            "namespace": Param("live-egp" if enabled else "fixture-split-20261222", type="string",
                               pattern=r"^[a-z0-9-]{1,32}$"),
            "day": Param("", type="string", pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
            "scenario": Param("initial", enum=["initial", "updated"]),
            "dbd_limit": Param(10, type="integer", minimum=1, maximum=100),
            "rss_daily_limit": Param(600, type="integer", minimum=1, maximum=10000),
            "rss_history_limit": Param(600, type="integer", minimum=0, maximum=10000),
            "backfill_start": Param("", type="string", pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
        },
        tags=["split-pipeline", "isolated-test"],
    )
    env = {
        "SPLIT_MODE": "{{ params.mode }}",
        "SPLIT_NAMESPACE": "{{ params.namespace }}",
        "SPLIT_DAY": "{{ params.day }}",
        "SPLIT_SCENARIO": "{{ params.scenario }}",
        "SPLIT_DBD_LIMIT": "{{ params.dbd_limit }}",
        "SPLIT_RSS_DAILY_LIMIT": "{{ params.rss_daily_limit }}",
        "SPLIT_RSS_HISTORY_LIMIT": "{{ params.rss_history_limit }}",
        "SPLIT_BACKFILL_START": "{{ params.backfill_start }}",
        "SPLIT_RUN_ID": "{{ dag.dag_id }}:{{ run_id }}",
        "SPLIT_RUN_AT": "{{ dag_run.run_after.isoformat() }}",
    }
    with dag:
        previous = None
        for task_id, stage in stages:
            task = BashOperator(
                task_id=task_id,
                bash_command=f"/home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/split_runner.py {stage}",
                env=env, append_env=True, do_xcom_push=False, skip_on_exit_code=99,
            )
            if previous:
                previous >> task
            previous = task
    return dag


egp_batch_pipeline = define("egp_batch_pipeline", "0 9 * * 1", [
    ("collect_egp_csv", "collect"), ("clean_egp_csv", "clean"), ("publish_egp_minio", "publish-egp")])
rss_pipeline = define("rss_pipeline", "5 17 * * *", [
    ("prepare_department_input", "prepare-rss"), ("collect_rss_minio", "rss")], timeout_hours=6)
dbd_pipeline = define("dbd_pipeline", "0 9 * * 2", [
    ("prepare_jp_no_input", "prepare-dbd"), ("fetch_dbd_publish_minio", "dbd")])
