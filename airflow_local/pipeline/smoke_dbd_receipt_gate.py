"""Synthetic DBD -> isolated SILO, legacy receipt adoption and zero-raw-write resume."""
from dataclasses import replace
from contextlib import closing
import hashlib
import json
import os
import sqlite3
from unittest.mock import patch
from urllib.parse import urlsplit
import uuid

from minio import Minio
from storage.minio_storage import MinioStorageSink
import dbd_round
from dbd_pipeline import collection
import test_dbd_resume as fixtures


def main():
    # Only usable on the dedicated fixture Docker network. No endpoint override.
    client = Minio('silo:9000', access_key=os.environ['MINIO_ROOT_USER'],
                   secret_key=os.environ['MINIO_ROOT_PASSWORD'], secure=False)
    bucket = 'local-v2-receipt-gate-' + uuid.uuid4().hex[:12]
    calls = []
    faulted = []
    scoped_timeouts = []
    pool = client._http
    class SpyPool:
        def __getattr__(self, name):
            return getattr(pool, name)
        def urlopen(self, method, url, *args, **kwargs):
            path = urlsplit(url).path
            calls.append((method, path))
            if '/derived/structured/' in path and kwargs.get('timeout') is not None:
                timeout = kwargs['timeout']
                scoped_timeouts.append((timeout.connect_timeout, timeout.read_timeout))
            response = pool.urlopen(method, url, *args, **kwargs)
            if (method == 'PUT' and path.endswith('/structured-data.sqlite3') and not faulted):
                from urllib3.exceptions import ReadTimeoutError
                faulted.append(True)
                raise ReadTimeoutError(None, 'fixture', 'synthetic timeout after commit')
            return response
    client._http = SpyPool()
    sink = MinioStorageSink(client, bucket)
    fixture = fixtures.ResumeTest('runTest')
    fixture.setUp()
    try:
        token = hashlib.sha256(b'silo:9000').hexdigest()[:16]
        batch = replace(fixture.batch, runtime=fixture.root/'silo'/token/'fixture')
        dbd_round.fetch_round(batch, 2, delay=0)
        with patch('storage.structured_snapshot.publish_sqlite', side_effect=RuntimeError('stop before SQLite')):
            try:
                dbd_round.publish_round(batch, 2, sink)
            except RuntimeError as exc:
                assert str(exc) == 'stop before SQLite'
            else:
                raise AssertionError('fault injection did not stop publication')
        assert not (batch.dbd/'ingestion-complete.json').exists()
        receipts = {p.name:p.read_bytes() for p in (batch.dbd/'raw-receipts').glob('*.json')}
        assert len(receipts) == 3
        # Reproduce the old production schema without changing receipt bytes.
        for proof in (batch.dbd/'raw-receipt-proofs').glob('*.json'):
            proof.unlink()
        (batch.dbd/'raw-verification-context.json').unlink()
        before = {obj.object_name:(obj.etag,obj.size) for obj in client.list_objects(bucket, prefix='raw/', recursive=True)}
        frontier = len(calls)
        with patch.object(collection, 'collect_one', side_effect=AssertionError('unexpected fetch')), \
             patch.object(sink, 'verify_record', side_effect=AssertionError('unexpected raw verification')), \
             patch.object(sink, 'put_artifact', side_effect=AssertionError('unexpected raw upload')), \
             patch('dbd_pipeline.storage.materialize', side_effect=AssertionError('unexpected raw materialize')), \
             patch('dbd_pipeline.structured_snapshot.stage_snapshot', side_effect=AssertionError('unexpected new snapshot')), \
             patch('dbd_pipeline.sqlite_export.import_observations', side_effect=AssertionError('unexpected SQLite rebuild')):
            result = dbd_round.publish_round(batch, 2, sink)
            cold_resume_calls = list(calls[frontier:])
            warm_start = len(calls)
            assert dbd_round.publish_round(batch, 2, sink)['status'] == 'already_stored'
            warm_calls = list(calls[warm_start:])
        after = {obj.object_name:(obj.etag,obj.size) for obj in client.list_objects(bucket, prefix='raw/', recursive=True)}
        assert before == after
        assert result['records'] == 5
        assert all((batch.dbd/'raw-receipts'/name).read_bytes() == data for name,data in receipts.items())
        assert all(json.loads(p.read_text())['basis'] == 'legacy_receipt'
                   for p in (batch.dbd/'raw-receipt-proofs').glob('*.json'))
        assert not [m for m,p in cold_resume_calls if p.startswith('/'+bucket+'/raw/')]
        assert not [m for m,p in warm_calls if m == 'PUT']
        assert len(faulted) == 1
        assert len([m for m,p in cold_resume_calls if m == 'PUT' and p.endswith('/structured-data.sqlite3')]) == 1
        assert scoped_timeouts and set(scoped_timeouts) == {(30, 120)}
        assert (batch.dbd/'ingestion-complete.json').exists()
        assert (batch.dbd/'cleanup-complete.json').exists()
        sqlproof = json.loads((batch.dbd/'sqlite-verification.json').read_text())
        response = client.get_object(bucket, sqlproof['result']['data_key'])
        try:
            data = response.read()
        finally:
            response.close();response.release_conn()
        assert hashlib.sha256(data).hexdigest() == sqlproof['result']['data_sha256']
        with closing(sqlite3.connect(':memory:')) as db:
            db.deserialize(data)
            assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
            assert not db.execute('PRAGMA foreign_key_check').fetchall()
            assert db.execute('SELECT count(*) FROM observations').fetchone()[0] == 5
        print('RECEIPT_GATE_SILO_SMOKE ' + json.dumps(dict(status='passed', bucket=bucket,
              records=5, legacy_receipts=3, raw_objects=len(before), raw_resume_requests=0,
              warm_puts=0, sqlite_integrity='ok', completion_marker=True,
              sqlite_commit_timeout_recovered=True, duplicate_sqlite_puts=0,
              connect_timeout=30, read_timeout=120, restaged=False)))
    finally:
        fixture.doCleanups()


if __name__ == '__main__':
    main()
