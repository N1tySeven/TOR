import unittest

import requests
import split_runner


class DbdExitPolicyTest(unittest.TestCase):
    def test_access_denial_stops_task_retries(self):
        for status in (401, 403, 429):
            with self.subTest(status=status):
                response = requests.Response()
                response.status_code = status
                error = requests.HTTPError(response=response)
                with self.assertRaises(SystemExit) as caught:
                    split_runner.run_entrypoint(lambda: (_ for _ in ()).throw(error), 'fetch-dbd')
                self.assertEqual(caught.exception.code, 77)

    def test_service_failure_remains_retryable(self):
        response = requests.Response()
        response.status_code = 502
        error = requests.HTTPError(response=response)
        with self.assertRaises(requests.HTTPError):
            split_runner.run_entrypoint(lambda: (_ for _ in ()).throw(error), 'fetch-dbd')

    def test_other_pipeline_steps_do_not_change_error_handling(self):
        response = requests.Response()
        response.status_code = 403
        error = requests.HTTPError(response=response)
        with self.assertRaises(requests.HTTPError):
            split_runner.run_entrypoint(lambda: (_ for _ in ()).throw(error), 'rss')


if __name__ == '__main__':
    unittest.main()
