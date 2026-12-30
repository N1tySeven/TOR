import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rss_backfill_ingest as rbi
from artifact_batch_v2 import BatchPublishError


class FakeS3:
    def __init__(self):
        self.buckets = set()
        self.objects = {}

    def bucket_exists(self, bucket):
        return bucket in self.buckets

    def make_bucket(self, bucket):
        self.buckets.add(bucket)

    def stat_object(self, bucket, key):
        if (bucket, key) not in self.objects:
            raise FileNotFoundError(key)
        return type("Stat", (), {"size": len(self.objects[(bucket, key)])})()

    def get_object(self, bucket, key):
        if (bucket, key) not in self.objects:
            raise FileNotFoundError(key)
        return io.BytesIO(self.objects[(bucket, key)])

    def put_object(self, bucket, key, data, length, content_type=None):
        body = data.read()
        assert len(body) == length
        self.objects[(bucket, key)] = body

    def _put_object(self, bucket, key, body, headers=None):
        if headers and headers.get("If-None-Match") == "*" and (bucket, key) in self.objects:
            raise FileExistsError(f"Object already exists: {key}")
        self.objects[(bucket, key)] = body


def _make_project(base: Path, fy: str, project_id: str, files: dict[str, bytes], *, complete=True, dept="0304", atype="15"):
    pdir = base / fy / project_id
    pdir.mkdir(parents=True, exist_ok=True)
    manifest_files = []
    for name, body in files.items():
        (pdir / name).write_bytes(body)
        manifest_files.append({
            "path": name,
            "bytes": len(body),
            "sha256": hashlib.sha256(body).hexdigest(),
            "artifact_role": "metadata_snapshot" if name == "project_info.json" else "source_artifact",
            "media_type": "application/json" if name.endswith(".json") else "application/pdf",
        })
    (pdir / "download-manifest.json").write_text(
        json.dumps({"version": 3, "project_id": project_id, "completed_at": "2026-12-27T00:00:00Z", "files": manifest_files}),
        encoding="utf-8",
    )
    info = {
        "project_id": project_id,
        "dept_id": dept,
        "anounce_type": atype,
        "rss_item": {"title": "Test", "pub_date": "2026-12-01"},
        "scraped_at": "2026-12-27T00:00:00Z",
    }
    if "project_info.json" not in files:
        (pdir / "project_info.json").write_text(json.dumps(info), encoding="utf-8")
    if complete:
        (pdir / ".download-complete").write_text("2026-12-27T00:00:00Z", encoding="utf-8")
    return pdir


class RssBackfillIngestTest(unittest.TestCase):
    def test_refuses_all_protected_live_buckets(self):
        for protected in ("egp-rss-raw", "egp-batch-cleaned", "identifier-registry", "dbd-raw"):
            with self.assertRaises(ValueError):
                rbi.validate_bucket(protected)
        self.assertEqual(rbi.validate_bucket("egp-rss-backfill-v2"), "egp-rss-backfill-v2")

    def test_endpoint_validation_guards(self):
        self.assertEqual(
            rbi.validate_storage_endpoint("http://100.68.114.8:39000", "http://100.68.114.8:39001"),
            ("100.68.114.8:39000", False),
        )
        for bad in (
            "http://user:pass@100.68.114.8:39000",
            "http://100.68.114.8:39000/prefix",
            "http://localhost:39000",
            "http://127.0.0.2:39000",
            "http://silo:9000",
            "http://minio:9000",
            "http://0.0.0.0:39000",
            "http://[::ffff:127.0.0.1]:39000",
        ):
            with self.assertRaises(ValueError, msg=bad):
                rbi.validate_storage_endpoint(bad)
        with self.assertRaises(ValueError):
            rbi.validate_storage_endpoint("http://100.68.114.8:39000", "http://100.68.114.8:39000")
        self.assertEqual(
            rbi.validate_storage_endpoint("http://127.0.0.1:39000", allow_loopback=True),
            ("127.0.0.1:39000", False),
        )

    def test_rejects_path_traversal_and_bad_manifests(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pdir = root / "2570" / "69000000001"
            pdir.mkdir(parents=True)
            (root / "secret.txt").write_bytes(b"secret")
            (pdir / ".download-complete").write_text("ok", encoding="utf-8")

            # Path traversal
            (pdir / "download-manifest.json").write_text(
                json.dumps({
                    "version": 3,
                    "project_id": "69000000001",
                    "files": [{"path": "../../secret.txt", "bytes": 6, "sha256": hashlib.sha256(b"secret").hexdigest()}],
                }),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                rbi.build_record_from_project_dir(pdir, "2570")

            # Non-dict JSON manifest
            (pdir / "download-manifest.json").write_text("[]", encoding="utf-8")
            with self.assertRaises(ValueError):
                rbi.build_record_from_project_dir(pdir, "2570")

            # project_id mismatch
            (pdir / "01_pB0.pdf").write_bytes(b"abc")
            (pdir / "download-manifest.json").write_text(
                json.dumps({
                    "version": 3,
                    "project_id": "69000000999",
                    "files": [{"path": "01_pB0.pdf", "bytes": 3, "sha256": hashlib.sha256(b"abc").hexdigest()}],
                }),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                rbi.build_record_from_project_dir(pdir, "2570")

            # Duplicate path entry
            (pdir / "download-manifest.json").write_text(
                json.dumps({
                    "version": 3,
                    "project_id": "69000000001",
                    "files": [
                        {"path": "01_pB0.pdf", "bytes": 3, "sha256": hashlib.sha256(b"abc").hexdigest()},
                        {"path": "01_pB0.pdf", "bytes": 3, "sha256": hashlib.sha256(b"abc").hexdigest()},
                    ],
                }),
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                rbi.build_record_from_project_dir(pdir, "2570")

    def test_whitespace_entity_refs_and_non_dict_project_info_and_same_sha(self):
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp) / "raw"
            same = b"%PDF-1.4\nsame\n%%EOF"
            pdir = _make_project(raw, "2570", "69000000020", {"01_pB0.pdf": same, "02_pB1.pdf": same})
            (pdir / "project_info.json").write_text(
                json.dumps({"dept_id": "   ", "anounce_type": "   "}), encoding="utf-8"
            )
            m1, _ = rbi.build_record_from_project_dir(pdir, "2570")
            self.assertEqual(len(m1.artifacts), 2)
            self.assertNotIn("dept_code", m1.artifacts[0].entity_refs)
            self.assertNotEqual(m1.artifacts[0].occurrence_id, m1.artifacts[1].occurrence_id)

            # Updating project_info.json changes version cleanly
            (pdir / "project_info.json").write_text("[]", encoding="utf-8")
            m2, _ = rbi.build_record_from_project_dir(pdir, "2570")
            self.assertNotEqual(m1.version, m2.version)

    def test_scan_publish_dedupe_verify_bucket_scoping_and_idempotent_rerun(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw_egp"
            state_db = root / "state.sqlite3"
            receipt = root / "receipt.json"
            shared_pdf = b"%PDF-1.4\nshared content\n%%EOF"
            unique_pdf = b"%PDF-1.4\nunique content\n%%EOF"

            _make_project(raw, "2570", "69000000001", {"01_pB0.pdf": shared_pdf})
            _make_project(raw, "2569", "68000000002", {"01_pB0.pdf": shared_pdf, "02_pB1.pdf": unique_pdf})
            _make_project(raw, "2570", "69000000003", {"01_pB0.pdf": unique_pdf}, complete=False)
            partial = raw / "2570" / ".partial" / "69000000004"
            partial.mkdir(parents=True)

            summary, pending = rbi.discover_pending_projects(raw, state_db, bucket="egp-rss-backfill-v2", target_id="fake-s3", limit=10)
            self.assertEqual(summary["total_complete"], 2)
            self.assertEqual(summary["skipped_incomplete"], 1)
            self.assertEqual([x["fiscal_year"] for x in pending], ["2570", "2569"])

            fake = FakeS3()
            res = rbi.ingest_batch(
                fake,
                "egp-rss-backfill-v2",
                pending,
                state_db,
                receipt,
                target_id="fake-s3",
                max_workers=2,
            )
            self.assertEqual(res["status"], "complete")
            self.assertEqual(res["record_count"], 2)
            self.assertEqual(res["blobs_uploaded"], 2)
            self.assertEqual(res["blobs_reused"], 1)

            ver = rbi.verify_receipt(fake, "egp-rss-backfill-v2", receipt, sample=10)
            self.assertEqual(ver["checked_manifests"], 2)
            self.assertEqual(ver["checked_blobs"], 3)

            # Wrong bucket must fail verify
            with self.assertRaises(ValueError):
                rbi.verify_receipt(fake, "other-bucket-v2", receipt, sample=10)

            # Same bucket + target skips both
            summary2, pending2 = rbi.discover_pending_projects(raw, state_db, bucket="egp-rss-backfill-v2", target_id="fake-s3", limit=10)
            self.assertEqual(summary2["already_verified"], 2)
            self.assertEqual(pending2, [])

            # Different bucket still queues both!
            summary3, pending3 = rbi.discover_pending_projects(raw, state_db, bucket="egp-rss-scratch-v2", target_id="fake-s3", limit=10)
            self.assertEqual(summary3["already_verified"], 0)
            self.assertEqual(len(pending3), 2)

    def test_partial_batch_persists_verified_and_verify_rejects_partial(self):
        class FailSecondPut(FakeS3):
            def __init__(self, fail_sha):
                super().__init__()
                self.fail_sha = fail_sha

            def put_object(self, bucket, key, data, length, content_type=None):
                if key.endswith(self.fail_sha):
                    raise OSError("simulated upload failure")
                super().put_object(bucket, key, data, length, content_type=content_type)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw_egp"
            state_db = root / "state.sqlite3"
            receipt = root / "receipt.json"
            good_pdf = b"%PDF-1.4\ngood\n%%EOF"
            bad_pdf = b"%PDF-1.4\nbad\n%%EOF"
            bad_sha = hashlib.sha256(bad_pdf).hexdigest()
            _make_project(raw, "2570", "69000000010", {"01_pB0.pdf": good_pdf})
            _make_project(raw, "2570", "69000000011", {"01_pB0.pdf": bad_pdf})

            _, pending = rbi.discover_pending_projects(raw, state_db, bucket="egp-rss-backfill-v2", target_id="fake-s3", limit=10)
            fake = FailSecondPut(bad_sha)
            with self.assertRaises(BatchPublishError):
                rbi.ingest_batch(
                    fake,
                    "egp-rss-backfill-v2",
                    pending,
                    state_db,
                    receipt,
                    target_id="fake-s3",
                    max_workers=2,
                )
            with self.assertRaises(ValueError):
                rbi.verify_receipt(fake, "egp-rss-backfill-v2", receipt, sample=10)

            summary_after, pending_after = rbi.discover_pending_projects(raw, state_db, bucket="egp-rss-backfill-v2", target_id="fake-s3", limit=10)
            self.assertEqual(summary_after["already_verified"], 1)
            self.assertEqual([x["project_id"] for x in pending_after], ["69000000011"])


if __name__ == "__main__":
    unittest.main()
