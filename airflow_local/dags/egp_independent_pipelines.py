"""Independent pipelines: live SILO or fixture Docker MinIO; schedules opt-in."""
import os
from datetime import timedelta
import pendulum
from airflow.sdk import DAG, Param
from airflow.sdk.exceptions import AirflowException, AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator

enabled = os.getenv("SPLIT_ENABLE_SCHEDULES") == "true"
START = pendulum.datetime(2026, 12, 22, tz="Asia/Bangkok")


class DbdFetchOperator(BashOperator):
    """Prevent task retries when the source denies or rate-limits access."""
    def execute(self, context):
        try:
            return super().execute(context)
        except AirflowException as exc:
            if str(exc).endswith('non-zero exit code 77.'):
                raise AirflowFailException('DBD access denied or rate limited; automatic retry stopped') from exc
            raise


def define(dag_id, cron, stages, timeout_hours=2):
    dag = DAG(
        dag_id=dag_id,
        description=f"Live: SILO / fixture: Docker MinIO. Planned ICT schedule: {cron}",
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
            "dbd_limit": Param(10, type="integer", minimum=0 if dag_id == "dbd_pipeline" else 1,
                               **({} if dag_id == "dbd_pipeline" else {"maximum": 100})),
            **({"dbd_batch_size": Param(100, type="integer", minimum=1, maximum=1000),
                "max_records": Param(None, type=["null", "integer"], minimum=0,
                                     description="Blank = dbd_limit; 0 = ALL new IDs")}
               if dag_id == "dbd_pipeline" else {}),
            "rss_daily_limit": Param(600, type="integer", minimum=1, maximum=10000),
            "rss_history_limit": Param(600, type="integer", minimum=0, maximum=10000),
            "rss_departments": Param("", type="string", pattern=r"^$|^[0-9]{4,5}(,[0-9]{4,5})*$"),
            "backfill_start": Param("", type="string", pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
        },
        tags=["split-pipeline", "silo-live", "minio-fixture"],
    )
    env = {
        "SPLIT_MODE": "{{ params.mode }}",
        "SPLIT_NAMESPACE": "{{ params.namespace }}",
        "SPLIT_DAY": "{{ params.day }}",
        "SPLIT_SCENARIO": "{{ params.scenario }}",
        "SPLIT_DBD_LIMIT": "{{ params.dbd_limit }}",
        "SPLIT_RSS_DAILY_LIMIT": "{{ params.rss_daily_limit }}",
        "SPLIT_RSS_HISTORY_LIMIT": "{{ params.rss_history_limit }}",
        "SPLIT_RSS_DEPARTMENTS": "{{ params.rss_departments }}",
        "SPLIT_BACKFILL_START": "{{ params.backfill_start }}",
        "SPLIT_RUN_ID": "{{ dag.dag_id }}:{{ run_id }}",
        "SPLIT_RUN_AT": "{{ dag_run.run_after.isoformat() }}",
    }
    if dag_id == "dbd_pipeline":
        env["SPLIT_DBD_LIMIT"] = "{{ params.max_records if params.max_records is not none else params.dbd_limit }}"
        env["SPLIT_DBD_BATCH_SIZE"] = "{{ params.dbd_batch_size }}"
    with dag:
        previous = None
        for task_id, stage in stages:
            is_dbd_fetch = dag_id == 'dbd_pipeline' and task_id == 'fetch_dbd'
            operator = DbdFetchOperator if is_dbd_fetch else BashOperator
            task = operator(
                task_id=task_id,
                bash_command=f"/home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/split_runner.py {stage}",
                env=env, append_env=True, do_xcom_push=False, skip_on_exit_code=99,
                **({'retries': 3, 'retry_delay': timedelta(minutes=30)} if is_dbd_fetch else {}),
                execution_timeout=timedelta(hours={"publish_egp_minio": 6,
                                                  "fetch_dbd_publish_minio": 168,
                                                  "fetch_dbd": 168,
                                                  "publish_dbd_storage": 168}.get(task_id, timeout_hours)),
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
    ("prepare_jp_no_input", "prepare-dbd"), ("fetch_dbd", "fetch-dbd"),
    ("publish_dbd_storage", "publish-dbd")])
