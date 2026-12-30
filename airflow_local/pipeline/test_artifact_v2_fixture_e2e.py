import hashlib
import io
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
from unittest.mock import patch
import unittest

import artifact_v2_fixture_e2e as fixture
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key


class MemorySilo:
    def __init__(self, objects):
        self.objects = objects

    def get_object(self, bucket, key):
        response = io.BytesIO(self.objects[bucket, key])
        response.release_conn = lambda: None
        return response

    def list_objects(self, bucket, prefix="", recursive=True):
        return [SimpleNamespace(object_name=key) for current_bucket, key in self.objects
                if current_bucket == bucket and key.startswith(prefix)]


def _verification_fixture(root):
    records = []
    objects = {}
    completed = {}
    for source, record_id, role, body in (
        ("egp-batch", "256910", "cleaned_csv", b"csv fixture"),
        ("dbd-datawarehouse", "0123456789012", "raw_json", b"shared source bytes"),
        ("egp-rss", "69000000001-OA-abc", "notice_pdf", b"shared source bytes"),
    ):
        digest = hashlib.sha256(body).hexdigest()
        entry = ArtifactEntry(source + "-1", role, role + ".dat", "fixture://" + record_id,
                              len(body), digest, blob_key(digest),
                              {"record_id": record_id})
        manifest = RecordManifest(source, "2026-12-30", record_id, "v1", (entry,))
        source_path = root / "verification-fixture" / f"record-{len(records)}.bin"
        source_path.parent.mkdir(parents=True, exist_ok=True)
        source_path.write_bytes(body)
        records.append((manifest, {entry.occurrence_id: source_path}))
        manifest_key = record_key(source, manifest.partition, record_id, "v1")
        manifest_bytes = (json.dumps(manifest.to_dict(), ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":")) + "\n").encode("utf-8")
        objects["lab-bucket", manifest_key] = manifest_bytes
        objects["lab-bucket", entry.blob_key] = body
        completed[manifest_key] = {"manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                                   "verified": True}
    root.mkdir(parents=True, exist_ok=True)
    fixture._write_staged_records(
        root, cleaner_status="already_complete", project_id="69000000001",
        jp_no="0123456789012", dept_code="0030", selected={}, records=records,
    )
    receipt = {"schema_version": "artifact-v2-batch-receipt-1", "status": "complete",
               "bucket": "lab-bucket", "target_id": "silo-lab:127.0.0.1:39100/lab-bucket",
               "input_fingerprint": "fixture-fingerprint",
               "expected_manifest_keys": sorted(completed), "verified_records": completed,
               "record_count": len(completed), "failures": {}}
    (root / "local-receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
    return MemorySilo(objects), records


class ArtifactV2FixtureE2ETests(unittest.TestCase):
    def test_publish_requires_complete_local_stage_before_touching_storage(self):
        class NoTouchSilo:
            def bucket_exists(self, _bucket):
                raise AssertionError("Storage must not be touched before local staging is validated")

        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaisesRegex(ValueError, "Missing or unsafe staged"):
                fixture.publish_artifacts(NoTouchSilo(), "lab-bucket", Path(temp), "127.0.0.1:39100")

    def test_completion_marker_is_written_only_after_all_remote_readbacks(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client, records = _verification_fixture(root)
            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"):
                summary = fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")

            marker = json.loads((root / "artifact-v2-complete.json").read_text(encoding="utf-8"))
            self.assertEqual(summary["status"], "passed")
            self.assertEqual(marker["status"], "complete")
            self.assertEqual(marker["record_count"], 3)
            self.assertEqual(marker["input_fingerprint"], "fixture-fingerprint")

    def test_failed_remote_readback_does_not_create_completion_marker(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client, records = _verification_fixture(root)
            first_entry = records[0][0].artifacts[0]
            client.objects["lab-bucket", first_entry.blob_key] = b"corrupt remote bytes"
            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"):
                with self.assertRaisesRegex(AssertionError, "Remote blob mismatch"):
                    fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")

            self.assertFalse((root / "artifact-v2-complete.json").exists())

    def test_interruption_before_completion_marker_leaves_no_marker_and_can_resume(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client, records = _verification_fixture(root)
            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"), \
                    patch.object(fixture, "_atomic_json", side_effect=OSError("simulated stop before marker")):
                with self.assertRaisesRegex(OSError, "simulated stop"):
                    fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")
            self.assertFalse((root / "artifact-v2-complete.json").exists())

            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"):
                summary = fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")

            self.assertEqual(summary["status"], "passed")
            self.assertTrue((root / "artifact-v2-complete.json").is_file())

    def test_tampered_remote_manifest_metadata_does_not_create_completion_marker(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client, records = _verification_fixture(root)
            manifest = records[0][0]
            key = record_key(manifest.source, manifest.partition, manifest.record_id, manifest.version)
            remote = json.loads(client.objects["lab-bucket", key])
            remote["metadata"]["tampered"] = True
            client.objects["lab-bucket", key] = json.dumps(
                remote, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode("utf-8") + b"\n"
            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"):
                with self.assertRaisesRegex(AssertionError, "Remote manifest differs"):
                    fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")

            self.assertFalse((root / "artifact-v2-complete.json").exists())

    def test_tampered_receipt_proof_does_not_create_completion_marker(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client, records = _verification_fixture(root)
            receipt_path = root / "local-receipt.json"
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            first_key = receipt["expected_manifest_keys"][0]
            receipt["verified_records"][first_key]["manifest_sha256"] = "0" * 64
            receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
            with patch.object(fixture, "_input_fingerprint", return_value="fixture-fingerprint"):
                with self.assertRaisesRegex(ValueError, "Receipt proof does not match"):
                    fixture.verify_artifacts(client, "lab-bucket", root, "127.0.0.1:39100")

            self.assertFalse((root / "artifact-v2-complete.json").exists())

    def test_fixture_cleanup_requires_completion_gate_and_stays_inside_root(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            receipt_path = root / "local-receipt.json"
            receipt = {"schema_version": "artifact-v2-batch-receipt-1", "status": "complete",
                       "bucket": "lab-bucket", "target_id": "silo-lab:127.0.0.1:39100/lab-bucket",
                       "input_fingerprint": "fixture-fingerprint", "record_count": 3}
            receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
            for name in ("source", "clean", "dbd-source", "rss-source-bundles"):
                path = root / name / "fixture.bin"
                path.parent.mkdir(parents=True)
                path.write_bytes(b"fixture only")
            standalone = root / "shared-fixture.pdf"
            standalone.write_bytes(b"fixture only")

            with self.assertRaisesRegex(ValueError, "completion marker"):
                fixture.cleanup_fixture(root, "lab-bucket", "127.0.0.1:39100")
            self.assertTrue((root / "source" / "fixture.bin").exists())

            marker = {"schema_version": "artifact-v2-completion-marker-1", "status": "complete",
                      "fixture_only": True, "bucket": "lab-bucket",
                      "target_id": receipt["target_id"],
                      "input_fingerprint": receipt["input_fingerprint"],
                      "record_count": receipt["record_count"],
                      "receipt_sha256": hashlib.sha256(receipt_path.read_bytes()).hexdigest()}
            (root / "artifact-v2-complete.json").write_text(json.dumps(marker), encoding="utf-8")
            result = fixture.cleanup_fixture(root, "lab-bucket", "127.0.0.1:39100")

            self.assertEqual(result["status"], "cleaned")
            self.assertFalse((root / "source").exists())
            self.assertFalse((root / "clean").exists())
            self.assertFalse((root / "dbd-source").exists())
            self.assertFalse((root / "rss-source-bundles").exists())
            self.assertFalse(standalone.exists())
            self.assertTrue(receipt_path.exists())
            self.assertTrue((root / "artifact-v2-complete.json").exists())

    def test_dbd_fixture_uses_existing_materializer_before_artifact_v2(self):
        with tempfile.TemporaryDirectory() as temp:
            record, paths = fixture._materialize_dbd_fixture(
                Path(temp), "0123456789012", b"%PDF-1.7\nfixture profile\n%%EOF\n"
            )

        self.assertEqual(record.source_id, "dbd-datawarehouse")
        self.assertEqual(record.source_record_id, "0123456789012")
        self.assertEqual(
            {artifact.logical_artifact_key for artifact in record.artifacts},
            {"raw.json", "company.json", "profile.pdf", "observation.json"},
        )
        self.assertEqual(set(paths), {artifact.logical_artifact_key for artifact in record.artifacts})

    def test_dbd_sqlite_snapshot_is_a_separate_artifact_v2_record(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            record, paths = fixture._materialize_dbd_fixture(
                root, "0123456789012", b"%PDF-1.7\nfixture profile\n%%EOF\n"
            )
            manifest, contents = fixture._dbd_sqlite_snapshot(root, record, paths)
            entry = manifest.artifacts[0]
            sqlite_path = contents[entry.occurrence_id]
            db = sqlite3.connect(sqlite_path)
            try:
                integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            finally:
                db.close()

        self.assertEqual(manifest.source, "dbd-datawarehouse-structured")
        self.assertEqual(manifest.record_id, record.partition_key)
        self.assertEqual(entry.role, "structured_sqlite_snapshot")
        self.assertEqual(entry.original_name, "structured-data.sqlite3")
        self.assertEqual(integrity, "ok")

    def test_dbd_sqlite_snapshot_is_deterministic_when_rebuilt(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            record, paths = fixture._materialize_dbd_fixture(
                root, "0123456789012", b"%PDF-1.7\nfixture profile\n%%EOF\n"
            )
            first_manifest, first_contents = fixture._dbd_sqlite_snapshot(root, record, paths)
            first_entry = first_manifest.artifacts[0]
            first_bytes = first_contents[first_entry.occurrence_id].read_bytes()
            second_manifest, second_contents = fixture._dbd_sqlite_snapshot(root, record, paths)
            second_entry = second_manifest.artifacts[0]
            second_bytes = second_contents[second_entry.occurrence_id].read_bytes()

        self.assertEqual(first_entry.sha256, second_entry.sha256)
        self.assertEqual(first_manifest.version, second_manifest.version)
        self.assertEqual(first_bytes, second_bytes)

    def test_rss_fixture_uses_existing_connector_loader_before_artifact_v2(self):
        with tempfile.TemporaryDirectory() as temp:
            record, paths = fixture._materialize_rss_fixture(
                Path(temp), "69000000001", "0030",
                b"%PDF-1.7\nfixture notice\n%%EOF\n",
            )

        self.assertEqual(record.source_id, "egp-rss")
        self.assertTrue(record.source_record_id.startswith("69000000001-OA-"))
        self.assertEqual(record.record_type, "announcement")
        self.assertEqual(len(record.artifacts), 1)
        self.assertEqual(set(paths), {record.artifacts[0].logical_artifact_key})

    def test_rss_fixture_rebuild_is_deterministic_after_local_cleanup(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            first, _ = fixture._materialize_rss_fixture(
                root, "69000000001", "0030", b"%PDF-1.7\nfixture notice\n%%EOF\n"
            )
            import shutil
            shutil.rmtree(root / "rss-source-bundles")
            second, _ = fixture._materialize_rss_fixture(
                root, "69000000001", "0030", b"%PDF-1.7\nfixture notice\n%%EOF\n"
            )

        self.assertEqual(first, second)

    def test_all_sources_keep_their_record_ids_entity_refs_and_hashes(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            _source, clean, _status = fixture._prepare_csv_fixture(root)
            egp, egp_paths, project_id, jp_no, dept_code = fixture._egp_batch_record(clean)
            dbd_record, dbd_paths = fixture._materialize_dbd_fixture(
                root, jp_no, b"%PDF-1.7\nshared synthetic source bytes\n%%EOF\n"
            )
            dbd_manifest, _ = fixture.from_source_record(
                dbd_record, dbd_paths, entity_refs={"jp_no": jp_no}
            )
            rss_record, rss_paths = fixture._materialize_rss_fixture(
                root, project_id, dept_code, b"%PDF-1.7\nshared synthetic source bytes\n%%EOF\n"
            )
            rss_manifest, _ = fixture.from_source_record(
                rss_record, rss_paths, entity_refs={"project_id": project_id, "dept_code": dept_code}
            )

        self.assertEqual(egp.source, "egp-batch")
        self.assertEqual(egp.metadata["project_ids"], [project_id])
        self.assertIn(jp_no, egp.metadata["jp_no_values"])
        for artifact in egp.artifacts:
            self.assertEqual(artifact.entity_refs["project_id"], project_id)
            self.assertEqual(artifact.entity_refs["jp_no"], jp_no)
            self.assertEqual(len(artifact.sha256), 64)
        self.assertEqual(dbd_record.source_id, "dbd-datawarehouse")
        self.assertEqual(dbd_record.source_record_id, jp_no)
        self.assertTrue(all(item.entity_refs["jp_no"] == jp_no for item in dbd_manifest.artifacts))
        self.assertEqual(rss_record.source_id, "egp-rss")
        self.assertTrue(all(item.entity_refs == {"project_id": project_id, "dept_code": dept_code}
                            for item in rss_manifest.artifacts))

    def test_isolated_silo_root_credentials_are_accepted(self):
        with patch.dict(os.environ, {
            "ARTIFACT_V2_TEST_ENDPOINT": "127.0.0.1:39100",
            "MINIO_ROOT_USER": "fixture-user",
            "MINIO_ROOT_PASSWORD": "fixture-password",
        }, clear=True), patch.object(fixture, "Minio") as minio:
            endpoint, _client, bucket = fixture._connection()

        self.assertEqual(endpoint, "127.0.0.1:39100")
        self.assertEqual(bucket, "artifact-v2-e2e-fixture")
        minio.assert_called_once_with(
            "127.0.0.1:39100", access_key="fixture-user",
            secret_key="fixture-password", secure=False,
        )

    def test_fixture_connection_refuses_non_lab_endpoint(self):
        with patch.dict(os.environ, {"ARTIFACT_V2_TEST_ENDPOINT": "100.10.20.30:9000"}, clear=True):
            with self.assertRaisesRegex(SystemExit, "Refusing non-lab SILO endpoint"):
                fixture._connection()

    def test_fixture_connection_refuses_missing_credentials(self):
        with patch.dict(os.environ, {"ARTIFACT_V2_TEST_ENDPOINT": "127.0.0.1:39100"}, clear=True):
            with self.assertRaisesRegex(SystemExit, "Set fixture-only SILO credentials"):
                fixture._connection()


if __name__ == "__main__":
    unittest.main()
