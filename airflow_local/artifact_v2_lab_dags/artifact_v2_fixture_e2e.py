"""Manual-only fixture E2E for the isolated local SILO artifact-v2 lab."""
import os
import re
from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


dag = DAG(
    dag_id="artifact_v2_fixture_e2e",
    description="Synthetic EGP Cleaner -> Registry -> DBD/RSS -> isolated SILO -> verified fixture cleanup; no schedule",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 29, tz="Asia/Bangkok"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=10)},
    tags=["fixture-only", "artifact-v2", "local-silo"],
)

pipeline = "/opt/repo/airflow_local/pipeline/artifact_v2_fixture_e2e.py"
lab_root = "/home/airflow/artifact-v2-e2e"
root = os.path.abspath(os.environ.get("ARTIFACT_V2_E2E_ROOT", f"{lab_root}/fixture-20261230d"))
if os.path.commonpath((lab_root, root)) != lab_root or root == lab_root:
    raise ValueError("ARTIFACT_V2_E2E_ROOT must stay inside the fixture volume")
bucket = os.environ.get("ARTIFACT_V2_TEST_BUCKET", "artifact-v2-e2e-airflow-20261230d")
if not re.fullmatch(r"artifact-v2-e2e-[a-z0-9-]+", bucket):
    raise ValueError("ARTIFACT_V2_TEST_BUCKET must use the fixture-only namespace")
environment = {
    "ARTIFACT_V2_TEST_ENDPOINT": "object-store:9000",
    "ARTIFACT_V2_TEST_BUCKET": bucket,
    "ARTIFACT_V2_E2E_ROOT": root,
    "PYTHONPATH": "/opt/repo/airflow_local/pipeline:/opt/repo:/opt/repo/DBD/src:/opt/repo/DBD/ingestion_pipeline:/opt/repo/rss-source",
    "PYTHONDONTWRITEBYTECODE": "1",
}

with dag:
    prepare_fixture = BashOperator(
        task_id="prepare_fixture_and_clean",
        bash_command=f'python "{pipeline}" prepare --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    publish_registry = BashOperator(
        task_id="publish_and_select_common_identifiers",
        bash_command=f'python "{pipeline}" registry --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    materialize = BashOperator(
        task_id="materialize_source_artifacts",
        bash_command=f'python "{pipeline}" materialize --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    publish_artifacts = BashOperator(
        task_id="publish_artifact_v2_parallel",
        bash_command=f'python "{pipeline}" publish --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    verify = BashOperator(
        task_id="verify_receipts_manifests_and_bytes",
        bash_command=f'python "{pipeline}" verify --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    cleanup = BashOperator(
        task_id="cleanup_verified_fixture_inputs",
        bash_command=f'python "{pipeline}" cleanup --root "$ARTIFACT_V2_E2E_ROOT"',
        env=environment, append_env=True, do_xcom_push=False,
    )
    prepare_fixture >> publish_registry >> materialize >> publish_artifacts >> verify >> cleanup
