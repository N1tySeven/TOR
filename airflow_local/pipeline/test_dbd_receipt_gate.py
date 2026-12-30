"""Receipt-trusted publication: synthetic bundles, no upstream or real storage."""
from collections import Counter
from contextlib import closing
import json
import sqlite3
import unittest
from unittest.mock import patch

import dbd_round
from dbd_pipeline import collection
import test_dbd_resume as fixtures


class ReceiptGateTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ResumeTest('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.batch, self.sink = self.fixture.batch, self.fixture.sink

    def fetch(self):
        dbd_round.fetch_round(self.batch, 2, delay=0)

    def test_verified_batches_are_not_remotely_rechecked_at_sqlite_or_cleanup(self):
        self.fetch()
        calls = Counter()
        original = self.sink.verify_record
        def verify(record):
            calls[record.source_record_id] += 1
            return original(record)
        with patch.object(self.sink, 'verify_record', verify), patch.object(
            collection, 'collect_one', side_effect=AssertionError('must not refetch')
        ):
            result = dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(result['records'], 5)
        self.assertEqual(dict(calls), dict.fromkeys(fixtures.IDS[:5], 1))
        self.assertTrue((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertTrue((self.batch.dbd/'cleanup-complete.json').exists())
        self.assertFalse(list(self.batch.observations.rglob('raw.json')))
        data = next(v for k, v in self.sink.client.items() if k.endswith('/structured-data.sqlite3'))
        with closing(sqlite3.connect(':memory:')) as db:
            db.deserialize(data)
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            self.assertEqual(db.execute('SELECT count(*) FROM observations').fetchone()[0], 5)

    def test_resume_trusts_completed_batch_and_does_not_materialize_it_again(self):
        import dbd_pipeline.storage as storage
        with patch.object(collection, 'collect_one', self.fixture.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fixture.deliver()
        before = (self.batch.dbd/'raw-receipts/00000001.json').read_bytes()
        materialize, verify = storage.materialize, self.sink.verify_record
        def materialize_new(path, day):
            if path.parent.parent.name in fixtures.IDS[:2]:
                raise AssertionError('completed raw was materialized again')
            return materialize(path, day)
        def verify_new(record):
            if record.source_record_id in fixtures.IDS[:2]:
                raise AssertionError('completed remote record was checked again')
            return verify(record)
        with patch.object(storage, 'materialize', materialize_new), patch.object(
            self.sink, 'verify_record', verify_new
        ):
            result = self.fixture.deliver()
        self.assertEqual(result['records'], 5)
        self.assertEqual((self.batch.dbd/'raw-receipts/00000001.json').read_bytes(), before)

    def test_legacy_receipt_is_adopted_without_claiming_a_new_remote_verification(self):
        with patch.object(collection, 'collect_one', self.fixture.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.fixture.deliver()
        proof = self.batch.dbd/'raw-receipt-proofs/00000001.json'
        proof.unlink(missing_ok=True)
        (self.batch.dbd/'raw-verification-context.json').unlink(missing_ok=True)
        before = (self.batch.dbd/'raw-receipts/00000001.json').read_bytes()
        self.fixture.deliver()
        adopted = json.loads(proof.read_text())
        self.assertEqual(adopted['basis'], 'legacy_receipt')
        self.assertIsNone(adopted['verified_at'])
        self.assertTrue(adopted['adopted_at'])
        self.assertEqual((self.batch.dbd/'raw-receipts/00000001.json').read_bytes(), before)

    def test_destination_change_rejects_cached_receipts(self):
        self.fetch()
        with patch('dbd_pipeline.structured_snapshot.publish_daily', side_effect=RuntimeError('offline')):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.sink.bucket = 'different-bucket'
        with self.assertRaisesRegex(ValueError, 'verification context'):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 5)

    def test_publish_only_refuses_incomplete_fetch_checkpoint_instead_of_fetching(self):
        self.fetch()
        path = self.batch.dbd/'groups/0.json'
        values = json.loads(path.read_text())
        values.pop(next(iter(values)))
        path.write_text(json.dumps(values))
        with patch.object(collection, 'collect_one', side_effect=AssertionError('must not fetch')):
            with self.assertRaisesRegex(ValueError, 'refusing fetch'):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())

    def test_completed_delivery_also_rejects_a_different_destination(self):
        self.fetch()
        self.fixture.deliver()
        self.sink.bucket = 'different-bucket'
        with self.assertRaisesRegex(ValueError, 'verification context'):
            self.fixture.deliver()

    def test_unknown_verification_policy_blocks_reuse(self):
        self.fetch()
        with patch('dbd_pipeline.structured_snapshot.publish_daily', side_effect=RuntimeError('offline')):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        path = self.batch.dbd/'raw-receipt-proofs/00000001.json'
        value = json.loads(path.read_text())
        value['context']['policy'] = 'unsupported-policy'
        path.write_text(json.dumps(value))
        with self.assertRaisesRegex(ValueError, 'receipt proof'):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())

    def test_cleanup_resume_requires_the_sqlite_verification_proof(self):
        self.fetch()
        save = dbd_round.save
        def stop_before_deletion(path, value):
            if path.name == 'cleanup-plan.json':
                raise PermissionError('simulated stop before cleanup')
            return save(path, value)
        with patch.object(dbd_round, 'save', stop_before_deletion):
            with self.assertRaises(PermissionError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertTrue((self.batch.dbd/'ingestion-complete.json').exists())
        (self.batch.dbd/'sqlite-verification.json').unlink()
        with self.assertRaisesRegex(ValueError, 'Missing SQLite verification proof'):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 5)

    def test_incomplete_sqlite_result_cannot_create_completion_marker(self):
        self.fetch()
        with patch('dbd_pipeline.structured_snapshot.publish_daily', return_value={
            'status': 'stored', 'project_count': 4
        }):
            with self.assertRaisesRegex(ValueError, 'SQLite verified result membership mismatch'):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 5)

    def test_corrupt_receipt_proof_blocks_sqlite_and_cleanup(self):
        self.fetch()
        with patch('dbd_pipeline.structured_snapshot.publish_daily', side_effect=RuntimeError('offline')):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        proof = self.batch.dbd/'raw-receipt-proofs/00000001.json'
        self.assertTrue(proof.exists(), 'verified batches require proof sidecars')
        value = json.loads(proof.read_text())
        value['receipt_sha256'] = '0'*64
        proof.write_text(json.dumps(value))
        with self.assertRaisesRegex(ValueError, 'receipt proof'):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 5)

    def test_sqlite_readback_failure_blocks_marker_and_preserves_raw(self):
        class CorruptSQL(fixtures.Objects):
            def put_object(self, bucket, key, stream, **kwargs):
                super().put_object(bucket, key, stream, **kwargs)
                if key.endswith('/structured-data.sqlite3'):
                    self[key] = b'corrupt readback'
        self.fetch()
        self.sink.client = CorruptSQL()
        with self.assertRaisesRegex(Exception, 'verification failed'):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertFalse((self.batch.dbd/'cleanup-plan.json').exists())
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 5)

    def test_sqlite_membership_error_blocks_marker_even_with_valid_raw_receipts(self):
        self.fetch()
        with patch('dbd_pipeline.structured_snapshot.publish_daily', side_effect=RuntimeError('offline')):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        database = self.batch.dbd/'structured'/f'{self.batch.date}.sqlite3'
        with closing(sqlite3.connect(database)) as db:
            with db:
                db.execute('UPDATE observations SET raw_sha256=?', ('0'*64,))
        with patch.object(self.sink, 'verify_record', side_effect=AssertionError('raw recheck')):
            with self.assertRaisesRegex(ValueError, 'matching verified raw commit'):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertFalse((self.batch.dbd/'cleanup-complete.json').exists())
