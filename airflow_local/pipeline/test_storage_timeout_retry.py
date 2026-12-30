import unittest
from unittest.mock import patch
from urllib3.exceptions import ReadTimeoutError

class StorageTimeoutRetryTests(unittest.TestCase):
    def test_wrapped_timeout_retries_and_preserves_commit(self):
        from dbd_pipeline.storage import storage_timeout_retry
        stored={};writes=[];attempts=[]
        def put():
            attempts.append(1)
            if 'blob' in stored:return 'already_stored'
            stored['blob']=b'raw';writes.append(1)
            try:raise ReadTimeoutError(None,'fixture','timeout after commit')
            except ReadTimeoutError as exc:raise RuntimeError('storage wrapper') from exc
        with patch('time.sleep') as sleep:
            result=storage_timeout_retry(put,operation='put_artifact',record_id='0653558001570')
        self.assertEqual(result,'already_stored')
        self.assertEqual(len(attempts),2);self.assertEqual(len(writes),1)
        sleep.assert_called_once_with(5)

    def test_persistent_timeout_is_bounded(self):
        from dbd_pipeline.storage import storage_timeout_retry
        with patch('time.sleep') as sleep:
            with self.assertRaises(TimeoutError):
                storage_timeout_retry(lambda:(_ for _ in ()).throw(TimeoutError()),operation='verify',record_id='1')
        self.assertEqual([c.args[0] for c in sleep.call_args_list],[5,15,30])

    def test_non_timeout_is_not_retried(self):
        from dbd_pipeline.storage import storage_timeout_retry
        with patch('time.sleep') as sleep:
            with self.assertRaises(ValueError):
                storage_timeout_retry(lambda:(_ for _ in ()).throw(ValueError('hash conflict')),operation='put',record_id='1')
        sleep.assert_not_called()
