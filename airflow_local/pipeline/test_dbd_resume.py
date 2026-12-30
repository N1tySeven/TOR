"""Synthetic Registry + actual DBD bundles; no live service credentials."""
import json
import io
import hashlib
from dataclasses import replace
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import split_runner as runner
from test_split_handoff import MemoryStore
from dbd_pipeline import collection
from dbd_pipeline.storage import LocalFilesystemSink
from dbd_round import deliver_round, dbd_groups

IDS = [f"{i:013}" for i in range(2, 8)]


class Objects(dict):
    def stat_object(self, bucket, key):
        if key not in self:
            error = KeyError(key)
            error.code = "NoSuchKey"
            raise error

    def get_object(self, bucket, key):
        response = io.BytesIO(self[key])
        response.release_conn = lambda: None
        return response

    def put_object(self, bucket, key, stream, **kwargs):
        if key in self:
            raise AssertionError("duplicate upload")
        self[key] = stream.read()


class ResumeTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        store = MemoryStore()
        reg = runner.identifiers
        reg.publish(store, reg.JP, "fixture", "2026-10", "v1", [
            dict(identifier_value=tax, source_record_id=f"P{i}", source_artifact_key="demo",
                 source_row=str(i)) for i, tax in enumerate(IDS)])
        sel = runner.pin(self.root, "dbd", "demo", store)["selection"]
        self.batch = runner.RegistryBatch(self.root / "dbd", "2026-12-26", 5,
                                         sel["selection_id"], Path(sel["directory"]))
        self.calls = []
        if self._testMethodName not in ("test_split_entrypoint_full_run", "test_split_entrypoint_fetch_then_publish"):
            self.enterContext(runner.fixture_dbd_context())
        self.collect = collection.collect_one
        self.sink = LocalFilesystemSink(self.root / "raw")
        self.sink.bucket = "dbd-test"
        self.sink.client = Objects()

    def deliver(self, *, audit_raw=False):
        return deliver_round(self.batch, 2, self.sink, delay=0, audit_raw=audit_raw)

    def test_fetch_does_not_read_entire_pdf_into_memory(self):
        original = Path.read_bytes
        def forbid_pdf_read_bytes(path):
            if path.name == "profile.pdf":
                raise AssertionError("whole PDF read")
            return original(path)
        self.batch = replace(self.batch, limit=1)
        with patch.object(Path, "read_bytes", forbid_pdf_read_bytes):
            list(dbd_groups(self.batch, 2, delay=0))
        self.assertEqual(json.loads(self.batch.summary.read_text())["processed"], 1)

    def test_publish_timeout_after_blob_commit_resumes_without_fetch(self):
        import dbd_round
        from urllib3.exceptions import ReadTimeoutError
        dbd_round.fetch_round(self.batch,2,delay=0)
        original=self.sink.put_artifact
        timed_out=[]
        def once(artifact,path):
            receipt=original(artifact,path)
            if not timed_out:
                timed_out.append(artifact.artifact_id)
                raise ReadTimeoutError(None,'fixture','after committed blob')
            return receipt
        with patch.object(self.sink,'put_artifact',once), patch('time.sleep') as sleep, \
             patch.object(collection,'collect_one',side_effect=AssertionError('duplicate fetch')):
            result=dbd_round.publish_round(self.batch,2,self.sink)
        self.assertEqual(result['records'],5)
        sleep.assert_called_once_with(5)
        self.assertTrue((self.batch.dbd/'ingestion-complete.json').exists())

    def test_materialize_streams_hashes_and_rejects_corruption(self):
        from dbd_pipeline.storage import materialize
        self.batch = replace(self.batch, limit=1)
        list(dbd_groups(self.batch, 2, delay=0))
        manifest = next(self.batch.observations.rglob("manifest.json"))
        expected = json.loads(manifest.read_text(encoding="utf-8"))
        original = Path.read_bytes
        def forbid_artifact_read_bytes(path):
            if path.name in ("raw.json", "company.json", "profile.pdf", "manifest.json"):
                raise AssertionError("whole-file read")
            return original(path)
        with patch.object(Path, "read_bytes", forbid_artifact_read_bytes):
            record, _ = materialize(manifest, self.batch.date)
            actual = {a.logical_artifact_key: a.sha256 for a in record.artifacts}
            for name, digest in expected["files"].items():
                self.assertEqual(actual[name], digest)
            with (manifest.parent / "profile.pdf").open("ab") as pdf:
                pdf.write(b"corrupt")
            with self.assertRaisesRegex(ValueError, "Artifact integrity mismatch"):
                materialize(manifest, self.batch.date)

    def test_fetch_then_publish_are_separate_and_cleanup_is_replay_safe(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        self.assertEqual(len(list(self.batch.observations.rglob("manifest.json"))), 5)
        self.assertFalse(list(self.sink.root.rglob("_STORED")))
        with patch.object(collection, "collect_one", side_effect=AssertionError("unexpected fetch")):
            self.assertEqual(dbd_round.publish_round(self.batch, 2, self.sink)["records"], 5)
            self.assertFalse(list(self.batch.observations.rglob("raw.json")))
            self.assertTrue(dbd_round.fetch_round(self.batch, 2, delay=0)["completed"])
            self.assertEqual(dbd_round.publish_round(self.batch, 2, self.sink)["records"], 5)
        self.assertTrue((self.batch.dbd / "checkpoint.json").exists())

    def test_publish_without_complete_fetch_refuses_cleanup(self):
        import dbd_round
        with self.assertRaisesRegex(ValueError, "fetch"):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse(list(self.sink.root.rglob("_STORED")))

    def test_fetch_resume_trusts_checkpoint_but_publish_rejects_corruption(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        with patch("dbd_pipeline.storage.materialize", side_effect=AssertionError("unexpected full verification")), \
                patch.object(collection, "collect_one", side_effect=AssertionError("unexpected refetch")):
            self.assertTrue(dbd_round.fetch_round(self.batch, 2, delay=0)["completed"])
        manifest = next(self.batch.observations.rglob("manifest.json"))
        with (manifest.parent / "profile.pdf").open("ab") as stream:
            stream.write(b"corruption")
        with self.assertRaisesRegex(ValueError, "Artifact integrity mismatch"):
            dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertFalse((self.batch.dbd / "cleanup-complete.json").exists())

    def test_fetch_resume_rejects_missing_checkpoint_manifest(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        manifest = next(self.batch.observations.rglob("manifest.json"))
        manifest.unlink()
        with patch.object(collection, "collect_one", side_effect=AssertionError("unexpected refetch")):
            with self.assertRaises(ValueError):
                dbd_round.fetch_round(self.batch, 2, delay=0)

    def test_failed_publish_preserves_all_local_raw(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        with patch.object(self.sink, "verify_record", side_effect=RuntimeError("offline")):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(len(list(self.batch.observations.rglob("raw.json"))), 5)
        self.assertFalse((self.batch.dbd / "cleanup-plan.json").exists())

    def test_partial_raw_batch_resume_keeps_existing_blobs_and_logs_safe_error_details(self):
        import dbd_round
        from storage.minio_storage import MinioStorageError
        dbd_round.fetch_round(self.batch, 2, delay=0)
        original_put = self.sink.put_artifact
        faulted = []
        def fail_once(artifact, path):
            if artifact.source_record_id == IDS[1] and len(faulted) < 4:
                faulted.append(True)
                try:
                    raise TimeoutError(110, 'SECRET_DO_NOT_LOG')
                except TimeoutError as cause:
                    raise MinioStorageError('upload failed for SECRET_DO_NOT_LOG') from cause
            return original_put(artifact, path)
        with patch.object(self.sink, 'put_artifact', side_effect=fail_once), patch('time.sleep'):
            with self.assertRaisesRegex(RuntimeError, 'not verified'):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(len(faulted), 4)
        logs = list((self.batch.dbd / 'logs').glob('ingest-*.jsonl'))
        entries = [json.loads(line) for p in logs for line in p.read_text(encoding='utf-8').splitlines()]
        failure = next(e for e in entries if e['status'] == 'failed')
        self.assertEqual(failure['operation'], 'put_artifact')
        self.assertEqual(failure['source_record_id'], IDS[1])
        self.assertEqual(failure['error_category'], 'MinioStorageError')
        self.assertEqual(failure['exception_chain'][-1]['type'], 'TimeoutError')
        self.assertEqual(failure['exception_chain'][-1]['errno'], 110)
        self.assertNotIn('SECRET_DO_NOT_LOG', json.dumps(failure))
        before = {p.relative_to(self.sink.root): (p.read_bytes(), p.stat().st_mtime_ns)
                  for p in (self.sink.root / 'raw' / '_blobs').rglob('*') if p.is_file()}
        self.assertTrue(before)
        self.assertFalse((self.batch.dbd / 'raw-receipts' / '00000001.json').exists())
        with patch.object(collection, 'collect_one', side_effect=AssertionError('unexpected refetch')):
            self.assertEqual(dbd_round.publish_round(self.batch, 2, self.sink)['records'], 5)
        for relative, expected in before.items():
            file = self.sink.root / relative
            self.assertEqual((file.read_bytes(), file.stat().st_mtime_ns), expected)

    def test_failed_sqlite_publish_preserves_all_local_raw(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        with patch("dbd_pipeline.structured_snapshot.publish_daily", side_effect=RuntimeError("offline")):
            with self.assertRaises(RuntimeError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(len(list(self.batch.observations.rglob("raw.json"))), 5)
        self.assertFalse((self.batch.dbd / "cleanup-plan.json").exists())

    def test_cleanup_retry_after_interruption_does_not_refetch_or_republish(self):
        import dbd_round
        dbd_round.fetch_round(self.batch, 2, delay=0)
        original = Path.unlink
        calls = []
        def interrupted(path, *args, **kwargs):
            if path.name == "raw.json":
                calls.append(path)
                if len(calls) == 2:
                    raise PermissionError("simulated")
            return original(path, *args, **kwargs)
        with patch.object(Path, "unlink", interrupted):
            with self.assertRaises(PermissionError):
                dbd_round.publish_round(self.batch, 2, self.sink)
        with patch.object(collection, "collect_one", side_effect=AssertionError("unexpected fetch")), \
                patch("dbd_pipeline.storage.publish_raw", side_effect=AssertionError("unexpected publish")):
            result = dbd_round.publish_round(self.batch, 2, self.sink)
        self.assertEqual(result["records"], 5)
        self.assertFalse(list(self.batch.observations.rglob("raw.json")))

    def test_delivery_resume_replay(self):
        with patch.object(collection, "collect_one", self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.deliver()
            self.assertEqual(len(list(self.sink.root.rglob("_STORED"))), 2)
            self.assertFalse(self.sink.client)
            self.assertEqual(self.deliver()["records"], 5)
            self.assertEqual(self.deliver()["status"], "already_stored")
        self.assertEqual(self.calls, IDS[:5])
        receipts = sorted((self.batch.dbd / "raw-receipts").glob("*.json"))
        self.assertEqual([len(json.loads(p.read_text())) for p in receipts], [2, 2, 1])
        self.assertEqual(len(list(self.sink.root.rglob("_STORED"))), 5)
        self.assertEqual(len(self.sink.client), 3)
        files = {k.split("/")[-1]: v for k,v in self.sink.client.items()}
        data = files["structured-data.sqlite3"]
        self.assertEqual(hashlib.sha256(data).hexdigest(), json.loads(files["_STORED"])["sqlite"]["sha256"])
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.deserialize(data)
        self.assertEqual(db.execute("pragma quick_check").fetchone()[0], "ok")
        self.assertEqual([r[0] for r in db.execute("select tax_id from observations order by tax_id")], IDS[:5])

    def test_failed_raw_stops_next_batch(self):
        with patch.object(self.sink, "verify_record", side_effect=RuntimeError("offline")):
            with self.assertRaises(RuntimeError):
                self.deliver()
        self.assertEqual(len(list(self.batch.observations.rglob("manifest.json"))), 2)
        self.assertFalse(self.sink.client)
        self.assertFalse(list((self.batch.dbd / "raw-receipts").glob("*.json")))
        self.assertEqual(self.deliver()["records"], 5)

    def test_explicit_audit_blocks_sqlite_and_cleanup_when_remote_record_is_missing(self):
        from types import SimpleNamespace
        with patch.object(collection, "collect_one", self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.deliver()
        verify = self.sink.verify_record
        put = self.sink.put_artifact
        def inaccessible(record):
            if record.source_record_id == IDS[0]:
                return SimpleNamespace(valid=False)
            return verify(record)
        def no_prior_upload(artifact, path):
            if artifact.source_record_id in IDS[:2]:
                raise AssertionError('previous batch was uploaded again')
            return put(artifact, path)
        with patch.object(self.sink, "verify_record", inaccessible), \
                patch.object(self.sink, 'put_artifact', no_prior_upload):
            with self.assertRaisesRegex(ValueError, 'Raw verification gate failed'):
                self.deliver(audit_raw=True)
        self.assertTrue(list(self.batch.observations.rglob('raw.json')))
        self.assertFalse(self.sink.client)
        self.assertFalse((self.batch.dbd / 'ingestion-complete.json').exists())
        self.assertFalse((self.batch.dbd / 'cleanup-complete.json').exists())

    def test_complete_receipt_skips_materialize_until_final_gate(self):
        import dbd_pipeline.storage as storage
        with patch.object(collection,'collect_one',self.interrupt):
            with self.assertRaises(KeyboardInterrupt):self.deliver()
        real_materialize=storage.materialize
        real_publish=storage.publish_raw
        progress=[]
        def guard(path,day):
            if path.parent.parent.name in IDS[:2] and not progress:
                raise AssertionError('completed batch reread raw before resume frontier')
            return real_materialize(path,day)
        def publishing(*args,**kwargs):
            progress.append(True)
            return real_publish(*args,**kwargs)
        with patch.object(storage,'materialize',guard),patch.object(storage,'publish_raw',publishing):
            self.assertEqual(self.deliver()['records'],5)
        self.assertTrue(progress)

    def test_explicit_audit_detects_completed_batch_local_raw_corruption(self):
        with patch.object(collection,'collect_one',self.interrupt):
            with self.assertRaises(KeyboardInterrupt):self.deliver()
        pdf=next(self.batch.observations.glob(f'{self.batch.date}/{IDS[0]}/*/profile.pdf'))
        with pdf.open('ab') as stream:stream.write(b'corrupt')
        with self.assertRaisesRegex(ValueError,'Artifact integrity mismatch'):
            self.deliver(audit_raw=True)
        self.assertFalse((self.batch.dbd/'ingestion-complete.json').exists())
        self.assertFalse(self.sink.client)

    def test_explicit_audit_blocks_sqlite_and_marker_until_missing_blob_is_restored(self):
        from dbd_pipeline.storage import materialize
        import dbd_round
        with patch.object(collection, 'collect_one', self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.deliver()
        manifest = next(self.batch.observations.glob(f'{self.batch.date}/{IDS[0]}/*/manifest.json'))
        record, paths = materialize(manifest, self.batch.date)
        artifact = next(a for a in record.artifacts if a.logical_artifact_key == 'raw.json')
        blob = self.sink.root / self.sink._content_key(artifact.sha256)
        self.assertTrue(blob.exists())
        blob.unlink()
        with self.assertRaisesRegex(ValueError, 'Raw verification gate failed'):
            self.deliver(audit_raw=True)
        self.assertFalse(self.sink.client)
        self.assertFalse((self.batch.dbd / 'ingestion-complete.json').exists())
        self.assertFalse((self.batch.dbd / 'cleanup-complete.json').exists())
        self.assertTrue(paths['raw.json'].exists())
        self.sink.put_artifact(artifact, paths['raw.json'])
        self.assertEqual(dbd_round.publish_round(self.batch, 2, self.sink)['records'], 5)
        self.assertTrue((self.batch.dbd / 'ingestion-complete.json').exists())
        self.assertTrue((self.batch.dbd / 'cleanup-complete.json').exists())

    def test_resume_rejects_incomplete_batch_receipt_without_upload(self):
        with patch.object(collection, 'collect_one', self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.deliver()
        receipt = self.batch.dbd / 'raw-receipts' / '00000001.json'
        data = json.loads(receipt.read_text(encoding='utf-8'))
        data.pop(next(iter(data)))
        receipt.write_text(json.dumps(data), encoding='utf-8')
        with patch.object(self.sink, 'put_artifact', side_effect=AssertionError('unexpected upload')):
            with self.assertRaises(ValueError):
                self.deliver()

    def test_resume_rejects_changed_receipt_identity_without_upload(self):
        with patch.object(collection, 'collect_one', self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.deliver()
        receipt = self.batch.dbd / 'raw-receipts' / '00000001.json'
        data = json.loads(receipt.read_text(encoding='utf-8'))
        data[next(iter(data))]['raw_sha256'] = '0' * 64
        receipt.write_text(json.dumps(data), encoding='utf-8')
        with patch.object(self.sink, 'put_artifact', side_effect=AssertionError('unexpected upload')):
            with self.assertRaises(ValueError):
                self.deliver()

    def test_invalid_response_is_not_a_miss(self):
        import dbd_search
        with patch.object(dbd_search, "search_company", return_value={"error": "unavailable"}):
            with self.assertRaisesRegex(ValueError, "Invalid"):
                collection.fetch_raw(IDS[0])

    def test_full_and_empty(self):
        self.batch = replace(self.batch, limit=0)
        self.assertEqual(self.deliver()["records"], 6)
        self.batch = replace(self.batch, date="2026-12-27")
        self.assertEqual(self.deliver()["records"], 0)
        self.assertEqual(len(self.sink.client), 3)

    def test_split_entrypoint_full_run(self):
        from split_storage import StorageTarget
        target = StorageTarget("minio:9000", False, dict(MINIO_ACCESS_KEY="fixture",
                               MINIO_SECRET_KEY="fixture"), "", "", "dbd-split-test-fixture-demo", "")
        self.sink.bucket = target.dbd
        with patch("dbd_pipeline.storage.sink_for", return_value=self.sink), \
                patch("pipeline_runner.check_dbd_bucket"):
            runner.process_dbd(self.root, "demo", self.batch.date, "fixture", None, target, 0, 2)
        self.assertEqual(len(list(self.sink.root.rglob("_STORED"))), 6)
        self.assertEqual(len(self.sink.client), 3)

    def test_split_entrypoint_fetch_then_publish(self):
        from split_storage import StorageTarget
        target = StorageTarget("minio:9000", False, dict(MINIO_ACCESS_KEY="fixture",
                               MINIO_SECRET_KEY="fixture"), "", "", "dbd-split-test-fixture-demo", "")
        self.sink.bucket = target.dbd
        runner.process_dbd(self.root, "demo", self.batch.date, "fixture", None, target, 0, 2, stage="fetch")
        self.assertFalse(list(self.sink.root.rglob("_STORED")))
        with patch("dbd_pipeline.storage.sink_for", return_value=self.sink), \
                patch("pipeline_runner.check_dbd_bucket"):
            runner.process_dbd(self.root, "demo", self.batch.date, "fixture", None, target, 0, 2, stage="publish")
        self.assertEqual(len(list(self.sink.root.rglob("_STORED"))), 6)
        self.assertEqual(len(self.sink.client), 3)
        self.assertFalse(list(self.batch.observations.rglob("raw.json")))

    def test_live_fetch_uses_half_second_delay_and_preserves_batch_size(self):
        from split_storage import StorageTarget
        target = StorageTarget("example.invalid:9000", False, {}, "", "", "dbd-raw", "")
        with patch("playwright.sync_api.sync_playwright") as playwright, \
                patch("dbd_round.fetch_round", return_value={"processed": 0, "completed": True}) as fetch, \
                patch.object(Path, "read_text", return_value='{"processed": 0}'), \
                patch.object(runner, "read_pin", return_value=({"selection": {
                    "selection_id": self.batch.revision, "directory": str(self.batch.clean)}},
                    self.root / "pin.json")), patch.object(runner, "write_json"):
            playwright.return_value.__enter__.return_value.chromium.executable_path = "fixture-browser"
            runner.process_dbd(self.root, "demo", self.batch.date, "live", None, target, 0, 100, stage="fetch")
        self.assertEqual(fetch.call_args.args[1], 100)
        self.assertEqual(fetch.call_args.kwargs["delay"], 0.5)

    def test_miss_trace_and_no_empty_snapshot(self):
        def miss(state, root, day, tax, **kwargs):
            raise ValueError("No exact company match" if tax == IDS[0] else "Ambiguous company match")
        with patch.object(collection, "collect_one", miss):
            self.assertEqual(self.deliver()["records"], 0)
        self.assertFalse(self.sink.client)
        trace = (self.batch.observations / self.batch.date / "no-exact-match-round.csv").read_text()
        self.assertIn("not_found", trace)
        self.assertIn("ambiguous_match", trace)
        self.assertIn("P0", trace)

    def test_snapshot_retry_no_refetch(self):
        with patch.object(self.sink.client, "put_object", side_effect=OSError("offline")):
            with self.assertRaises(RuntimeError):
                self.deliver()
        with patch.object(collection, "collect_one", side_effect=AssertionError("duplicate")):
            self.assertEqual(self.deliver()["records"], 5)
        self.assertEqual(len(self.sink.client), 3)

    def test_transport_timeout_recovers_without_duplicate_observations(self):
        from requests.exceptions import ReadTimeout
        attempts = []

        def sometimes_timeout(state, root, day, tax, **kwargs):
            attempts.append(tax)
            if tax == IDS[2] and attempts.count(tax) == 1:
                raise ReadTimeout("simulated")
            return self.collect(state, root, day, tax, **kwargs)

        with patch.object(collection, "collect_one", sometimes_timeout), patch("dbd_round.time.sleep") as sleep:
            self.assertEqual(self.deliver()["records"], 5)
        self.assertEqual(attempts, [IDS[0], IDS[1], IDS[2], IDS[2], IDS[3], IDS[4]])
        sleep.assert_called_once_with(2)
        self.assertEqual(len(list(self.sink.root.rglob("_STORED"))), 5)

    def test_exhausted_transport_retry_resumes_without_refetching(self):
        from requests.exceptions import ReadTimeout
        attempts = []

        def timeout(state, root, day, tax, **kwargs):
            attempts.append(tax)
            if tax == IDS[2]:
                raise ReadTimeout("simulated")
            return self.collect(state, root, day, tax, **kwargs)

        with patch.object(collection, "collect_one", timeout), patch("dbd_round.time.sleep") as sleep:
            with self.assertRaises(ReadTimeout):
                self.deliver()
            self.assertEqual([c.args[0] for c in sleep.call_args_list], [2, 4, 8])
        self.assertEqual(attempts, [IDS[0], IDS[1]] + [IDS[2]] * 4)
        resumed = []

        def collect_remaining(state, root, day, tax, **kwargs):
            resumed.append(tax)
            return self.collect(state, root, day, tax, **kwargs)

        with patch.object(collection, "collect_one", collect_remaining):
            self.assertEqual(self.deliver()["records"], 5)
        self.assertEqual(resumed, IDS[2:5])

    def test_rate_limit_stops_without_transport_retry(self):
        import requests
        response = requests.Response()
        response.status_code = 429
        attempts = []

        def limited(state, root, day, tax, **kwargs):
            attempts.append(tax)
            raise requests.HTTPError(response=response)

        with patch.object(collection, "collect_one", limited), patch("dbd_round.time.sleep") as sleep:
            with self.assertRaises(requests.HTTPError):
                self.deliver()
        self.assertEqual(attempts, [IDS[0]])
        sleep.assert_not_called()

    def test_profile_404_retry_recovers(self):
        import dbd_search
        attempts = []
        def fetch(state, root, day, tax, **kwargs):
            attempts.append(tax)
            if tax == IDS[0] and attempts.count(tax) == 1:
                raise dbd_search.ProfileNotFoundError()
            return self.collect(state, root, day, tax, **kwargs)
        with patch.object(collection, "collect_one", fetch), patch("dbd_round.time.sleep") as sleep:
            self.assertEqual(self.deliver()["records"], 5)
        self.assertEqual(attempts[:2], [IDS[0], IDS[0]])
        sleep.assert_called_once_with(2)

    def test_persistent_profile_404_trace_is_separate_and_retriable_in_future(self):
        import dbd_search, dbd_round
        calls = []
        def fetch(state, root, day, tax, **kwargs):
            calls.append(tax)
            if tax == IDS[0]:
                raise dbd_search.ProfileNotFoundError()
            return self.collect(state, root, day, tax, **kwargs)
        with patch.object(collection, "collect_one", fetch), patch("dbd_round.time.sleep"):
            dbd_round.fetch_round(self.batch, 2, delay=0)
            self.assertEqual(calls.count(IDS[0]), 4)
            summary = json.loads(self.batch.summary.read_text())
            self.assertEqual(summary["profile_not_found"], 1)
            self.assertEqual(summary["not_found"], 0)
            trace = (self.batch.observations / self.batch.date / "profile-not-found-round.csv").read_text(encoding="utf-8-sig")
            self.assertIn("profile_not_found", trace)
            self.assertIn("P0", trace)
            self.assertEqual(dbd_round.publish_round(self.batch, 2, self.sink)["records"], 4)
        marker = json.loads((self.batch.dbd / "ingestion-complete.json").read_text())
        self.assertNotIn(IDS[0], marker["no_match_tax_ids"])
        from dbd_pipeline.state import State
        self.assertIn(IDS[0], State(self.batch.registry).select("new"))

    def interrupt(self, state, root, day, tax, **kwargs):
        self.calls.append(tax)
        result = self.collect(state, root, day, tax, **kwargs)
        if len(self.calls) == 3:
            raise KeyboardInterrupt
        return result

    def test_resume_mid_batch(self):
        with patch.object(collection, "collect_one", self.interrupt):
            with self.assertRaises(KeyboardInterrupt):
                list(dbd_groups(self.batch, 2, delay=0))
            groups = list(dbd_groups(self.batch, 2, delay=0))
        self.assertEqual(self.calls, IDS[:5])
        self.assertEqual([[p.parent.parent.name for p in g] for g in groups],
                         [IDS[:2], IDS[2:4], IDS[4:5]])
        self.assertEqual(json.loads(self.batch.summary.read_text())["processed"], 5)

    def test_distinct_misses(self):
        import dbd_search
        with patch.object(dbd_search, "search_company", return_value={"contents": []}):
            with self.assertRaisesRegex(ValueError, "No exact"):
                collection.fetch_raw(IDS[0])
        with patch.object(dbd_search, "search_company", return_value={"contents": [{"jpNo": IDS[0]}]*2}):
            with self.assertRaisesRegex(ValueError, "Ambiguous"):
                collection.fetch_raw(IDS[0])

