import tempfile
import unittest
from pathlib import Path

class LocalRunnerTests(unittest.TestCase):
    def test_registry_provenance_uses_actual_blob_key(self):
        from local_v2_runner import registry_rows, file_record
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'contracts.csv';path.write_bytes(b'fixture')
            manifest,_=file_record('egp-batch','2026-10','256910',{'contracts.csv':path})
            rows=list(registry_rows([{'source_artifact_key':'old/contracts.csv','source_row':'2'}],manifest))
            self.assertEqual(rows[0]['source_artifact_key'],manifest.artifacts[0].blob_key)
            self.assertEqual(rows[0]['source_row'],'2')

    def test_upload_stream_is_closed_after_publication(self):
        from local_v2_runner import file_record
        from artifact_publisher_v2 import publish_record
        from test_artifact_publisher_v2 import MemoryS3
        class Capture(MemoryS3):
            def put_object(self,bucket,key,data,length,content_type=None):
                self.stream=data
                return super().put_object(bucket,key,data,length,content_type)
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'x.pdf';path.write_bytes(b'fixture')
            manifest,paths=file_record('rss','2026-10-29','001',{'x.pdf':path})
            client=Capture();publish_record(client,'local-v2-rss',manifest,paths)
            self.assertTrue(client.stream.closed)

    def test_remote_target_is_rejected_before_connection(self):
        from local_v2_runner import validate_target
        with self.assertRaises(ValueError):
            validate_target('production:9000', 'egp-local-v2-test')

    def test_non_lab_bucket_is_rejected(self):
        from local_v2_runner import validate_target
        with self.assertRaises(ValueError):
            validate_target('silo:9000', 'dbd-raw')

    def test_empty_stage_cannot_be_published(self):
        from local_v2_runner import read_stage
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises((ValueError, FileNotFoundError)):
                read_stage(Path(tmp), 'rss')

    def test_verification_does_not_create_receipt_or_repair_storage(self):
        from local_v2_runner import stage, file_record, publish
        from test_artifact_publisher_v2 import MemoryS3
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);path=root/'notice.pdf';path.write_bytes(b'fixture')
            stage(root,'rss',[file_record('rss','2026-10-29','001',{'notice.pdf':path})])
            client=MemoryS3()
            with self.assertRaises((ValueError,FileNotFoundError)):
                publish(root,'rss',client,'local-v2-rss','silo:9000',verify_only=True)
            self.assertEqual(client.puts,[])
            self.assertFalse((root/'rss'/'complete.json').exists())
