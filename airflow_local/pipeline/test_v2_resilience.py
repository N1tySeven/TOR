import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from artifact_batch_v2 import BatchPublishError, publish_batch_resumable
from artifact_publisher_v2 import publish_record
from artifact_v2 import record_key
from test_artifact_batch_v2 import FailManifestOnce, make_record


class ResilienceTests(unittest.TestCase):
    def test_test_silo_client_has_bounded_120_second_read_timeout(self):
        from local_v2_runner import make_test_client
        client=make_test_client('silo:9000','fixture','fixture-password')
        settings=client._http.connection_pool_kw['timeout']
        self.assertEqual(settings.connect_timeout,30)
        self.assertEqual(settings.read_timeout,120)
    def test_completed_receipt_skips_remote_reads(self):
        record = make_record('69000000001', b'alpha')
        client = FailManifestOnce('never')
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp)/'receipt.json'
            args = dict(target_id='local/lab', input_fingerprint='f', reuse_receipt_proofs=True)
            publish_batch_resumable(client, 'lab', [record], receipt, **args)
            client.objects['lab',record[0].artifacts[0].blob_key]=b'wrong'
            with patch.object(client,'stat_object',side_effect=AssertionError('unexpected read')):
                result=publish_batch_resumable(client,'lab',[record],receipt,**args)
            self.assertEqual(result['record_count'],1)

    def test_default_resume_rechecks_remote_and_detects_corruption(self):
        record = make_record('69000000001', b'alpha')
        client = FailManifestOnce('never')
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp)/'receipt.json'
            args = dict(target_id='local/lab', input_fingerprint='f')
            publish_batch_resumable(client, 'lab', [record], receipt, **args)
            client.objects['lab',record[0].artifacts[0].blob_key]=b'wrong'
            with self.assertRaises(BatchPublishError):
                publish_batch_resumable(client, 'lab', [record], receipt, **args)

    def test_timeout_after_blob_commit_does_not_upload_again(self):
        record = make_record('69000000001', b'alpha')
        class Committed(FailManifestOnce):
            def put_object(self,bucket,key,data,length,content_type=None):
                super().put_object(bucket,key,data,length,content_type)
                if key.startswith('blobs/'):
                    raise TimeoutError('after commit')
        client=Committed('never')
        with patch('time.sleep'):
            result=publish_record(client,'lab',*record)
        self.assertTrue(result['verified'])
        self.assertEqual(sum(k.startswith('blobs/') for _,k in client.puts),1)

    def test_persistent_timeout_is_bounded(self):
        record=make_record('69000000001',b'alpha')
        class Down(FailManifestOnce):
            calls=0
            def put_object(self,*args,**kwargs):
                self.calls+=1
                raise TimeoutError('down')
        client=Down('never')
        with patch('time.sleep') as sleep:
            with self.assertRaises(TimeoutError):publish_record(client,'lab',*record)
        self.assertEqual(client.calls,4)
        self.assertEqual([c.args[0] for c in sleep.call_args_list],[5,15,30])

    def test_wrapped_timeout_retries_but_permission_error_does_not(self):
        from urllib3.exceptions import ReadTimeoutError, ProtocolError
        record=make_record('69000000001',b'alpha')
        class Fault(FailManifestOnce):
            attempts=0
            def put_object(self,*args,**kwargs):
                self.attempts+=1
                if self.attempts==1:
                    raise ProtocolError('connection',ReadTimeoutError(None,'fixture','timeout'))
                return super().put_object(*args,**kwargs)
        client=Fault('never')
        with patch('time.sleep'):
            self.assertTrue(publish_record(client,'lab',*record)['verified'])
        self.assertEqual(client.attempts,2)
        class Denied(FailManifestOnce):
            attempts=0
            def put_object(self,*args,**kwargs):
                self.attempts+=1
                raise PermissionError('denied')
        client=Denied('never')
        with patch('time.sleep') as sleep:
            with self.assertRaises(PermissionError):publish_record(client,'lab',*record)
        self.assertEqual(client.attempts,1);sleep.assert_not_called()

    def test_missing_blob_blocks_final_verification_without_marker(self):
        from local_v2_runner import stage,file_record,publish
        from test_artifact_publisher_v2 import MemoryS3
        class Compatible(MemoryS3):
            def get_object(self,bucket,key):
                response=super().get_object(bucket,key)
                response.release_conn=lambda:None
                return response
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);p=root/'x.pdf';p.write_bytes(b'alpha')
            rec=file_record('rss','2026-12-29','a',{'x.pdf':p})
            stage(root,'rss',[rec]);client=Compatible()
            publish(root,'rss',client,'lab','local')
            del client.objects['lab',rec[0].artifacts[0].blob_key]
            with self.assertRaises((ValueError,KeyError)):
                publish(root,'rss',client,'lab','local',verify_only=True)
            self.assertFalse((root/'rss'/'complete.json').exists())

    def test_final_verify_recovers_transient_read_timeout_before_marker(self):
        from local_v2_runner import stage,file_record,publish
        from test_artifact_publisher_v2 import MemoryS3
        class FlakyRead(MemoryS3):
            fail=False
            def get_object(self,bucket,key):
                if self.fail:
                    self.fail=False
                    raise TimeoutError('transient')
                response=super().get_object(bucket,key)
                response.release_conn=lambda:None
                return response
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);p=root/'notice.pdf';p.write_bytes(b'alpha')
            stage(root,'rss',[file_record('rss','2026-12-29','a',{'notice.pdf':p})])
            client=FlakyRead();publish(root,'rss',client,'lab','local')
            client.fail=True
            with patch('time.sleep'):
                publish(root,'rss',client,'lab','local',verify_only=True)
            self.assertTrue((root/'rss'/'complete.json').exists())

    def test_publish_does_not_mark_complete_until_separate_readback(self):
        from local_v2_runner import stage,file_record,publish
        from test_artifact_publisher_v2 import MemoryS3
        class Compatible(MemoryS3):
            def get_object(self,bucket,key):
                response=super().get_object(bucket,key);response.release_conn=lambda:None
                return response
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);p=root/'notice.pdf';p.write_bytes(b'alpha')
            stage(root,'rss',[file_record('rss','2026-12-29','a',{'notice.pdf':p})])
            client=Compatible();publish(root,'rss',client,'lab','local')
            self.assertFalse((root/'rss'/'complete.json').exists())
            publish(root,'rss',client,'lab','local',verify_only=True)
            self.assertTrue((root/'rss'/'complete.json').exists())

    def test_resume_uses_existing_staged_sqlite_and_refuses_changed_bytes(self):
        from local_v2_runner import stage,file_record,publish
        from test_artifact_publisher_v2 import MemoryS3
        class Compatible(MemoryS3):
            def get_object(self,bucket,key):
                response=super().get_object(bucket,key);response.release_conn=lambda:None
                return response
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);p=root/'structured.sqlite3';p.write_bytes(b'pinned sqlite fixture')
            stage(root,'dbd',[file_record('dbd-structured','2026-12-29','a',{'structured.sqlite3':p})])
            before=(root/'dbd'/'stage.json').read_bytes()
            client=Compatible();publish(root,'dbd',client,'lab','local')
            with patch.object(client,'put_object',side_effect=AssertionError('duplicate PUT')):
                publish(root,'dbd',client,'lab','local')
            self.assertEqual(before,(root/'dbd'/'stage.json').read_bytes())
            p.write_bytes(b'changed sqlite fixture')
            with self.assertRaises((ValueError,AssertionError)):
                publish(root,'dbd',client,'lab','local',verify_only=True)
            self.assertFalse((root/'dbd'/'complete.json').exists())
