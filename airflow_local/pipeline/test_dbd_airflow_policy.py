import importlib.util
import unittest
from datetime import timedelta
from unittest.mock import patch

try:
    from airflow.sdk.exceptions import AirflowException, AirflowFailException
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    AirflowException = None

if AirflowException is not None:
    spec = importlib.util.spec_from_file_location('independent_dags', '/opt/airflow/dags/egp_independent_pipelines.py')
    dags = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dags)


@unittest.skipIf(AirflowException is None, 'Airflow SDK is not installed in the pipeline environment')
class DbdAirflowPolicyTest(unittest.TestCase):
    def test_fetch_retries_after_30_minutes(self):
        fetch = dags.dbd_pipeline.get_task('fetch_dbd')
        self.assertGreater(fetch.retries, 0)
        self.assertEqual(fetch.retry_delay, timedelta(minutes=30))
        self.assertEqual(dags.dbd_pipeline.get_task('prepare_jp_no_input').retries, 0)

    def test_access_denial_fails_without_airflow_retry(self):
        task = dags.dbd_pipeline.get_task('fetch_dbd')
        with patch.object(BashOperator, 'execute', side_effect=AirflowException(
                'Bash command failed. The command returned a non-zero exit code 77.')):
            with self.assertRaises(AirflowFailException):
                task.execute({})

    def test_other_errors_remain_retryable(self):
        task = dags.dbd_pipeline.get_task('fetch_dbd')
        with patch.object(BashOperator, 'execute', side_effect=AirflowException(
                'Bash command failed. The command returned a non-zero exit code 1.')):
            with self.assertRaises(AirflowException) as caught:
                task.execute({})
            self.assertNotIsInstance(caught.exception, AirflowFailException)
