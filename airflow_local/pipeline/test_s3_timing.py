import io
import unittest

class S3TimingTests(unittest.TestCase):
    def test_headers_credentials_and_query_are_never_logged(self):
        from dbd_pipeline.s3_timing import TimingPool
        class Pool:
            def urlopen(self,*args,**kwargs):
                return type('Response',(),{'status':200,'data':b'secret body'})()
        events=[]
        response=TimingPool(Pool(),events.append).urlopen('PUT','https://user:pass@server/bucket/key?token=SECRET',
            body=b'SECRET',headers={'Authorization':'SECRET'},preload_content=True)
        self.assertEqual(response.status,200)
        self.assertEqual(events[0]['operation'],'PUT')
        self.assertNotIn('SECRET',str(events));self.assertNotIn('pass',str(events))
        self.assertEqual(events[0]['path'],'/bucket/key')

    def test_streaming_get_records_body_time_and_preserves_cleanup(self):
        from dbd_pipeline.s3_timing import TimingPool
        class Response(io.BytesIO):
            status=200
            def release_conn(self):self.released=True
        raw=Response(b'pdf bytes')
        class Pool:
            def urlopen(self,*args,**kwargs):return raw
        events=[];response=TimingPool(Pool(),events.append).urlopen('GET','http://silo/b/k',preload_content=False)
        self.assertEqual(response.read(),b'pdf bytes')
        response.close();response.release_conn()
        self.assertTrue(raw.closed);self.assertTrue(raw.released)
        self.assertEqual([e['phase'] for e in events],['headers','body_complete'])
        self.assertEqual(events[-1]['response_bytes'],9)

    def test_timeout_is_logged_and_original_exception_propagates(self):
        from dbd_pipeline.s3_timing import TimingPool
        error=TimeoutError('SECRET')
        class Pool:
            def urlopen(self,*args,**kwargs):raise error
        events=[]
        with self.assertRaises(TimeoutError) as caught:
            TimingPool(Pool(),events.append).urlopen('HEAD','http://silo/b/k')
        self.assertIs(caught.exception,error)
        self.assertEqual(events[0]['operation'],'STAT')
        self.assertNotIn('SECRET',str(events))

    def test_log_write_failure_does_not_fail_publication(self):
        from dbd_pipeline.s3_timing import JsonTimingLog
        from unittest.mock import patch
        from pathlib import Path
        with patch.object(Path,'mkdir',side_effect=PermissionError('fixture')):
            log=JsonTimingLog('unused.jsonl')
            log({'operation':'PUT'})
        self.assertTrue(log.warned)

    def test_body_timeout_retains_original_error_and_releases_response(self):
        from dbd_pipeline.s3_timing import TimingPool
        error=TimeoutError('SECRET')
        class Response:
            status=200
            def read(self,*args,**kwargs):raise error
            def close(self):self.closed=True
            def release_conn(self):self.released=True
        raw=Response()
        class Pool:
            def urlopen(self,*args,**kwargs):return raw
        events=[];response=TimingPool(Pool(),events.append).urlopen('GET','http://silo/b/k',preload_content=False)
        with self.assertRaises(TimeoutError) as caught:response.read()
        response.close();response.release_conn()
        self.assertIs(caught.exception,error)
        self.assertEqual(events[-1]['phase'],'body_failed')
        self.assertTrue(raw.closed and raw.released)
        self.assertNotIn('SECRET',str(events))
