from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[2]
DAG = ROOT / "airflow_local" / "artifact_v2_lab_dags" / "artifact_v2_fixture_e2e.py"
COMPOSE = ROOT / "airflow_local" / "artifact_v2_lab.compose.yaml"


class ArtifactV2AirflowDagTests(unittest.TestCase):
    def test_fixture_dag_materializes_all_sources_before_parallel_publish(self):
        source = DAG.read_text(encoding="utf-8")
        self.assertIn('task_id="materialize_source_artifacts"', source)
        self.assertIn('bash_command=f\'python "{pipeline}" materialize', source)
        self.assertIn("prepare_fixture >> publish_registry >> materialize >> publish_artifacts", source)

    def test_fixture_dag_uses_runtime_python_and_six_ordered_tasks_with_cleanup_gate(self):
        source = DAG.read_text(encoding="utf-8")
        for task in (
            "prepare_fixture_and_clean",
            "publish_and_select_common_identifiers",
            "materialize_source_artifacts",
            "publish_artifact_v2_parallel",
            "verify_receipts_manifests_and_bytes",
            "cleanup_verified_fixture_inputs",
        ):
            self.assertIn(f'task_id="{task}"', source)
        self.assertIn("schedule=None", source)
        self.assertIn("bash_command=f'python ", source)
        self.assertNotIn("/home/airflow/pipeline-venv/bin/python", source)
        self.assertIn("prepare_fixture >> publish_registry >> materialize >> publish_artifacts >> verify >> cleanup", source)

    def test_airflow_test_runner_is_opt_in_and_isolated_on_lab_network(self):
        source = COMPOSE.read_text(encoding="utf-8")
        dag_source = DAG.read_text(encoding="utf-8")
        self.assertIn("airflow-test:", source)
        self.assertIn('"airflow-test"', source)
        self.assertIn("artifact_v2_lab", source)
        self.assertIn("artifact_v2_lab_dags", source)
        self.assertIn("artifact_v2_fixture_e2e.py", source)
        self.assertIn("airflow db migrate", source)
        self.assertIn("$$AIRFLOW_HOME", source)
        self.assertIn("artifact_v2_airflow_test_work_v2:/home/airflow/artifact-v2-e2e", source)
        self.assertIn('f"{lab_root}/fixture-20261230d"', dag_source)
        self.assertIn('"artifact-v2-e2e-airflow-20261230d"', dag_source)

    def test_fixture_dag_allows_per_run_isolated_bucket_and_receipt_root(self):
        source = DAG.read_text(encoding="utf-8")
        self.assertIn('os.environ.get("ARTIFACT_V2_E2E_ROOT"', source)
        self.assertIn('os.environ.get("ARTIFACT_V2_TEST_BUCKET"', source)


if __name__ == "__main__":
    unittest.main()
