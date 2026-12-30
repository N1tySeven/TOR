"""Synthetic pinned SQLite transfer faults; no source requests or real credentials."""
from dataclasses import replace
import hashlib
import json
import unittest
from unittest.mock import patch

import dbd_round
from dbd_pipeline import collection
import test_dbd_resume as fixtures


class SQLiteRetryTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.ResumeTest('runTest')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.batch = replace(self.fixture.batch, limit=1)
        self.sink = self.fixture.sink
        dbd_round.fetch_round(self.batch, 2, delay=0)

    def publish(self):
        return dbd_round.publish_round(self.batch, 2, self.sink)

    def test_timeout_before_object_commit_retries_the_same_snapshot(self):
        class Flaky(fixtures.Objects):
            attempts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                if key.endswith('/structured-data.sqlite3'):
                    self.attempts += 1
                    if self.attempts == 1:raise TimeoutError('SECRET')
                return super().put_object(bucket, key, stream, **kwargs)
        self.sink.client = Flaky()
        with patch('time.sleep') as sleep:
            self.assertEqual(self.publish()['records'], 1)
        self.assertEqual(self.sink.client.attempts, 2)
        sleep.assert_called_once_with(5)
        self.assertTrue((self.batch.dbd/'sqlite-verification.json').exists())

    def test_timeout_after_object_commit_reuses_bytes_without_duplicate_put(self):
        class Committed(fixtures.Objects):
            attempts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                super().put_object(bucket, key, stream, **kwargs)
                if key.endswith('/structured-data.sqlite3'):
                    self.attempts += 1
                    raise TimeoutError('SECRET after remote commit')
        self.sink.client = Committed()
        with patch('time.sleep'):
            self.assertEqual(self.publish()['records'], 1)
        self.assertEqual(self.sink.client.attempts, 1)
        self.assertTrue((self.batch.dbd/'ingestion-complete.json').exists())

    def test_readback_timeout_retries_verification_without_another_put(self):
        class Readback(fixtures.Objects):
            reads = 0
            puts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                if key.endswith('/structured-data.sqlite3'):self.puts += 1
                return super().put_object(bucket, key, stream, **kwargs)
            def get_object(self, bucket, key):
                if key.endswith('/structured-data.sqlite3'):
                    self.reads += 1
                    if self.reads == 1:raise TimeoutError('SECRET readback')
                return super().get_object(bucket, key)
        self.sink.client = Readback()
        with patch('time.sleep'):
            self.assertEqual(self.publish()['records'], 1)
        self.assertEqual(self.sink.client.puts, 1)
        self.assertEqual(self.sink.client.reads, 2)

    def test_persistent_timeout_is_bounded_and_keeps_pending_snapshot_and_raw(self):
        class Offline(fixtures.Objects):
            attempts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                self.attempts += 1
                raise TimeoutError('SECRET')
        self.sink.client = Offline()
        with patch('time.sleep') as sleep:
            with self.assertRaises(Exception):self.publish()
        self.assertEqual(self.sink.client.attempts, 4)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [5,15,30])
        self.assertTrue((self.batch.dbd/'structured_delivery'/self.batch.date/'pending.json').exists())
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertFalse((self.batch.dbd/'cleanup-complete.json').exists())
        self.assertEqual(len(list(self.batch.observations.rglob('raw.json'))), 1)

    def test_wrong_readback_bytes_are_not_retried_or_marked_complete(self):
        class Corrupt(fixtures.Objects):
            attempts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                self.attempts += 1
                super().put_object(bucket, key, stream, **kwargs)
                self[key] = b'wrong bytes'
        self.sink.client = Corrupt()
        with patch('time.sleep') as sleep:
            with self.assertRaisesRegex(Exception, 'verification failed'):self.publish()
        self.assertEqual(self.sink.client.attempts, 1)
        sleep.assert_not_called()
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())

    def test_non_timeout_storage_error_is_not_retried(self):
        class Denied(fixtures.Objects):
            attempts = 0
            def put_object(self, bucket, key, stream, **kwargs):
                self.attempts += 1
                raise PermissionError('SECRET access denied')
        self.sink.client = Denied()
        with patch('time.sleep') as sleep:
            with self.assertRaises(Exception):self.publish()
        self.assertEqual(self.sink.client.attempts, 1)
        sleep.assert_not_called()

    def test_pending_resume_does_not_fetch_import_or_create_another_snapshot(self):
        with patch('storage.structured_snapshot.publish_sqlite', side_effect=RuntimeError('stop after pin')):
            with self.assertRaisesRegex(RuntimeError, 'stop after pin'):self.publish()
        stage = self.batch.dbd/'structured_delivery'/self.batch.date
        version = json.loads((stage/'pending.json').read_text())['version']
        paths = [stage/version/'structured-data.sqlite3', stage/version/'structured-manifest.json']
        before = [(p.stat().st_mtime_ns,hashlib.sha256(p.read_bytes()).hexdigest()) for p in paths]
        with patch('dbd_pipeline.structured_snapshot.stage_snapshot', side_effect=AssertionError('new snapshot')), \
             patch('dbd_pipeline.sqlite_export.import_observations', side_effect=AssertionError('SQLite rebuild')), \
             patch.object(collection, 'collect_one', side_effect=AssertionError('new fetch')), \
             patch.object(self.sink, 'verify_record', side_effect=AssertionError('raw recheck')):
            self.assertEqual(self.publish()['records'], 1)
        self.assertEqual([(p.stat().st_mtime_ns,hashlib.sha256(p.read_bytes()).hexdigest()) for p in paths], before)
        self.assertFalse((stage/'pending.json').exists())
        self.assertTrue((self.batch.dbd/'ingestion-complete.json').exists())

    def test_sqlite_timeout_scope_does_not_change_the_raw_client(self):
        from minio import Minio
        from dbd_pipeline.structured_io import sqlite_client
        class Pool:
            def __init__(self):self.timeouts=[]
            def urlopen(self, *args, **kwargs):
                self.timeouts.append(kwargs.get('timeout'))
                return object()
        client = Minio('silo:9000',access_key='fixture',secret_key='fixture-password',secure=False)
        pool = Pool();client._http=pool
        scoped = sqlite_client(client)
        scoped._http.urlopen('PUT','http://silo:9000/fixture/object')
        client._http.urlopen('PUT','http://silo:9000/fixture/raw')
        self.assertEqual(pool.timeouts[0].connect_timeout, 30)
        self.assertEqual(pool.timeouts[0].read_timeout, 120)
        self.assertIsNone(pool.timeouts[1])
        self.assertIs(client._http,pool)
