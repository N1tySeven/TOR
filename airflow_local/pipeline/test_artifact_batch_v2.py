import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import artifact_batch_v2
from artifact_batch_v2 import BatchPublishError, publish_batch_resumable
from artifact_publisher_v2 import publish_record
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key


class FailManifestOnce:
    def __init__(self, key_to_fail):
        self.objects = {}
        self.puts = []
        self.key_to_fail = key_to_fail
        self.failed = False

    def stat_object(self, bucket, key):
        if (bucket, key) not in self.objects:
            raise FileNotFoundError(key)
        return type("Stat", (), {"size": len(self.objects[bucket, key])})()

    def get_object(self, bucket, key):
        import io
        return io.BytesIO(self.objects[bucket, key])

    def put_object(self, bucket, key, data, length, content_type=None):
        body = data.read()
        if key == self.key_to_fail and not self.failed:
            self.failed = True
            raise OSError("fixture interruption before manifest PUT")
        if len(body) != length:
            raise ValueError("wrong content length")
        self.objects[bucket, key] = body
        self.puts.append((bucket, key))

    def _put_object(self, bucket, key, body, headers=None):
        headers = headers or {}
        if headers.get("If-None-Match") == "*" and (bucket, key) in self.objects:
            raise FileExistsError(key)
        if key == self.key_to_fail and not self.failed:
            self.failed = True
            raise OSError("fixture interruption before manifest PUT")
        self.objects[bucket, key] = body
        self.puts.append((bucket, key))

    def list_objects(self, bucket, prefix="", recursive=True):
        return [type("Item", (), {"object_name": key})()
                for b, key in self.objects if b == bucket and key.startswith(prefix)]


def make_record(record_id, body):
    sha = hashlib.sha256(body).hexdigest()
    entry = ArtifactEntry("raw", "raw_file", f"{record_id}.pdf", "fixture://record",
                          len(body), sha, blob_key(sha), {"project_id": record_id})
    manifest = RecordManifest("egp-rss", "2026-12-29", record_id, "v1", (entry,))
    return manifest, {entry.occurrence_id: body}


class ArtifactBatchV2Tests(unittest.TestCase):
    def test_interrupted_batch_resumes_and_keeps_per_record_receipts(self):
        one = make_record("69000000001", b"alpha")
        two = make_record("69000000002", b"beta")
        fail_key = "records/egp-rss/2026-12-29/69000000002/v1/manifest.json"
        client = FailManifestOnce(fail_key)
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp) / "raw-receipt.json"
            with self.assertRaises(BatchPublishError) as raised:
                publish_batch_resumable(client, "lab", [one, two], receipt,
                                        target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
                                        max_workers=2)
            self.assertEqual(raised.exception.receipt["status"], "partial")
            first = json.loads(receipt.read_text(encoding="utf-8"))
            self.assertEqual(first["status"], "partial")
            self.assertEqual(len(first["verified_records"]), 1)
            puts_before_resume = len(client.puts)

            result = publish_batch_resumable(client, "lab", [one, two], receipt,
                                             target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
                                             max_workers=2)
            self.assertEqual(result["status"], "complete")
            final = json.loads(receipt.read_text(encoding="utf-8"))
            self.assertEqual(len(final["verified_records"]), 2)
            self.assertEqual(final["failures"], {})
            # Resume verifies prior content; only the failed manifest needs a PUT.
            self.assertEqual(len(client.puts), puts_before_resume + 1)
            self.assertEqual(sum(key.startswith("blobs/") for _, key in client.puts), 2)

    def test_receipt_cannot_be_reused_for_different_input_or_target(self):
        record = make_record("69000000001", b"alpha")
        client = FailManifestOnce("never")
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp) / "receipt.json"
            publish_batch_resumable(client, "lab", [record], receipt,
                                    target_id="silo-lab:39100/lab", input_fingerprint="sha256:one")
            with self.assertRaisesRegex(ValueError, "input_fingerprint"):
                publish_batch_resumable(client, "lab", [record], receipt,
                                        target_id="silo-lab:39100/lab", input_fingerprint="sha256:two")

    def test_resume_after_final_receipt_commit_interruption_does_not_reupload(self):
        record = make_record("69000000001", b"alpha")
        client = FailManifestOnce("never")
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp) / "receipt.json"
            atomic_json = artifact_batch_v2._atomic_json
            failed = {"value": False}

            def fail_once_at_complete(path, value):
                if value.get("status") == "complete" and not failed["value"]:
                    failed["value"] = True
                    raise OSError("fixture interruption before final receipt commit")
                return atomic_json(path, value)

            with patch.object(artifact_batch_v2, "_atomic_json", fail_once_at_complete):
                with self.assertRaisesRegex(OSError, "before final receipt commit"):
                    publish_batch_resumable(
                        client, "lab", [record], receipt,
                        target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
                    )

            partial = json.loads(receipt.read_text(encoding="utf-8"))
            self.assertEqual(partial["status"], "partial")
            self.assertEqual(len(partial["verified_records"]), 1)
            writes_before_resume = len(client.puts)

            result = publish_batch_resumable(
                client, "lab", [record], receipt,
                target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
            )

            self.assertEqual(result["status"], "complete")
            self.assertEqual(len(client.puts), writes_before_resume)

    def test_receipt_schema_mismatch_is_rejected(self):
        record = make_record("69000000001", b"alpha")
        client = FailManifestOnce("never")
        with tempfile.TemporaryDirectory() as temp:
            receipt = Path(temp) / "receipt.json"
            publish_batch_resumable(
                client, "lab", [record], receipt,
                target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
            )
            data = json.loads(receipt.read_text(encoding="utf-8"))
            data["schema_version"] = "artifact-v1-old"
            receipt.write_text(json.dumps(data), encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "schema_version"):
                publish_batch_resumable(
                    client, "lab", [record], receipt,
                    target_id="silo-lab:39100/lab", input_fingerprint="sha256:fixture",
                )


if __name__ == "__main__":
    unittest.main()
