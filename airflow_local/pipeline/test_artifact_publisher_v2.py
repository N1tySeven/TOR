import hashlib
import io
import unittest

from artifact_v2 import ArtifactEntry, RecordManifest, blob_key
from artifact_publisher_v2 import publish_record, publish_records_parallel


class MemoryS3:
    def __init__(self):
        self.objects = {}
        self.puts = []
        self.conditional_puts = []
        self.blind_stat_keys = set()
        self.truncated_get_keys = set()
        self.timeout_after_conditional_put = set()
        self._guard = __import__("threading").Lock()

    def stat_object(self, bucket, key):
        if (bucket, key) in self.blind_stat_keys:
            self.blind_stat_keys.remove((bucket, key))
            raise FileNotFoundError(key)
        if (bucket, key) not in self.objects:
            raise FileNotFoundError(key)
        return type("Stat", (), {"size": len(self.objects[bucket, key])})()

    def get_object(self, bucket, key):
        body = self.objects[bucket, key]
        if (bucket, key) in self.truncated_get_keys:
            self.truncated_get_keys.remove((bucket, key))
            body = body[:-1]
        return io.BytesIO(body)

    def put_object(self, bucket, key, data, length, content_type=None):
        body = data.read()
        if len(body) != length:
            raise ValueError("wrong content length")
        self.objects[bucket, key] = body
        self.puts.append((bucket, key))

    def _put_object(self, bucket, key, data, headers=None):
        headers = headers or {}
        with self._guard:
            self.conditional_puts.append((bucket, key, headers.get("If-None-Match")))
            if headers.get("If-None-Match") == "*" and (bucket, key) in self.objects:
                raise FileExistsError(key)
            self.objects[bucket, key] = data
            self.puts.append((bucket, key))
            if (bucket, key) in self.timeout_after_conditional_put:
                self.timeout_after_conditional_put.remove((bucket, key))
                raise TimeoutError("fixture timeout after object commit")


def make_manifest(name, body, project):
    digest = hashlib.sha256(body).hexdigest()
    artifact = ArtifactEntry("notice-pdf", "source_artifact", name, "fixture://source",
                             len(body), digest, blob_key(digest), {"project_id": project})
    return RecordManifest("rss", "2569", project, "v1", (artifact,))


class ArtifactPublisherV2Tests(unittest.TestCase):
    def test_same_bytes_publish_one_blob_and_keep_two_record_manifests(self):
        s3 = MemoryS3()
        one = make_manifest("a.pdf", b"same-content", "69000000001")
        two = make_manifest("renamed.pdf", b"same-content", "69000000002")
        publish_record(s3, "lab", one, {"notice-pdf": b"same-content"})
        publish_record(s3, "lab", two, {"notice-pdf": b"same-content"})
        blob_puts = [k for _, k in s3.puts if k.startswith("blobs/")]
        manifest_puts = [k for _, k in s3.puts if k.startswith("records/")]
        self.assertEqual(len(blob_puts), 1)
        self.assertEqual(len(manifest_puts), 2)

    def test_existing_blob_is_read_back_and_verified_before_reuse(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"wanted", "69000000001")
        entry = manifest.artifacts[0]
        s3.objects["lab", entry.blob_key] = b"corrupt"
        with self.assertRaises(ValueError):
            publish_record(s3, "lab", manifest, {"notice-pdf": b"wanted"})
        self.assertEqual(s3.puts, [])

    def test_same_size_different_bytes_under_claimed_hash_fails_without_manifest(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"wanted", "69000000001")
        entry = manifest.artifacts[0]
        s3.objects["lab", entry.blob_key] = b"wrong!"
        with self.assertRaisesRegex(ValueError, "SHA-256 collision/content mismatch"):
            publish_record(s3, "lab", manifest, {"notice-pdf": b"wanted"})
        self.assertEqual(s3.objects["lab", entry.blob_key], b"wrong!")
        self.assertEqual(s3.puts, [])

    def test_truncated_readback_fails_closed_then_resume_reuses_intact_blob(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"raw bytes", "69000000001")
        entry = manifest.artifacts[0]
        s3.objects["lab", entry.blob_key] = b"raw bytes"
        s3.truncated_get_keys.add(("lab", entry.blob_key))

        with self.assertRaisesRegex(ValueError, "SHA-256 collision/content mismatch"):
            publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})
        self.assertNotIn(("lab", "records/rss/2569/69000000001/v1/manifest.json"), s3.objects)

        result = publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})
        self.assertEqual(result["blobs_uploaded"], 0)
        self.assertEqual(result["blobs_reused"], 1)
        self.assertTrue(result["verified"])

    def test_missing_blob_is_uploaded_then_read_back(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"raw bytes", "69000000001")
        publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})
        self.assertEqual(s3.objects["lab", manifest.artifacts[0].blob_key], b"raw bytes")

    def test_manifest_is_created_with_conditional_put(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"raw bytes", "69000000001")
        result = publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})
        conditional_manifests = [item for item in s3.conditional_puts if item[1].startswith("records/")]
        self.assertEqual(len(conditional_manifests), 1)
        self.assertEqual(conditional_manifests[0][2], "*")
        self.assertTrue(result["verified"])

    def test_manifest_race_reuses_identical_remote_bytes_without_overwrite(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"raw bytes", "69000000001")
        publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})
        key = next(k for b, k in s3.objects if k.startswith("records/"))
        original = s3.objects["lab", key]
        s3.blind_stat_keys.add(("lab", key))

        result = publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})

        self.assertFalse(result["manifest_created"])
        self.assertEqual(s3.objects["lab", key], original)
        self.assertEqual(sum(k == key for _, k in s3.puts), 1)

    def test_manifest_conflict_is_refused_when_racing_writer_commits_different_bytes(self):
        s3 = MemoryS3()
        first = make_manifest("a.pdf", b"raw bytes", "69000000001")
        conflicting = make_manifest("renamed.pdf", b"raw bytes", "69000000001")
        publish_record(s3, "lab", first, {"notice-pdf": b"raw bytes"})
        key = next(k for b, k in s3.objects if k.startswith("records/"))
        original = s3.objects["lab", key]
        s3.blind_stat_keys.add(("lab", key))

        with self.assertRaisesRegex(ValueError, "(?i)immutable manifest conflict"):
            publish_record(s3, "lab", conflicting, {"notice-pdf": b"raw bytes"})

        self.assertEqual(s3.objects["lab", key], original)
        self.assertEqual(sum(k == key for _, k in s3.puts), 1)

    def test_manifest_timeout_after_commit_is_reconciled_by_readback(self):
        s3 = MemoryS3()
        manifest = make_manifest("a.pdf", b"raw bytes", "69000000001")
        key = "records/rss/2569/69000000001/v1/manifest.json"
        s3.timeout_after_conditional_put.add(("lab", key))

        result = publish_record(s3, "lab", manifest, {"notice-pdf": b"raw bytes"})

        self.assertTrue(result["verified"])
        self.assertEqual(sum(k == key for _, k in s3.puts), 1)
        self.assertFalse(s3.timeout_after_conditional_put)
        self.assertEqual(s3.objects["lab", key], (
            __import__("json").dumps(manifest.to_dict(), ensure_ascii=False, sort_keys=True,
                                      separators=(",", ":")) + "\n"
        ).encode("utf-8"))

    def test_parallel_preserves_record_order_and_rejects_duplicate_identity(self):
        s3 = MemoryS3()
        one = make_manifest("a.pdf", b"first", "69000000001")
        two = make_manifest("b.pdf", b"second", "69000000002")
        result = publish_records_parallel(
            s3, "lab", [(one, {"notice-pdf": b"first"}),
                        (two, {"notice-pdf": b"second"})], max_workers=2)
        self.assertEqual([r["manifest_key"] for r in result],
                         ["records/rss/2569/69000000001/v1/manifest.json",
                          "records/rss/2569/69000000002/v1/manifest.json"])
        with self.assertRaises(ValueError):
            publish_records_parallel(s3, "lab", [(one, {"notice-pdf": b"first"}),
                                                    (one, {"notice-pdf": b"first"})])

    def test_parallel_duplicate_content_stress_is_idempotent_on_warm_resume(self):
        s3 = MemoryS3()
        records = []
        for index in range(64):
            body = f"shared-payload-{index % 8}".encode("ascii")
            manifest = make_manifest(f"notice-{index}.pdf", body, f"6900000{index:06d}")
            records.append((manifest, {"notice-pdf": body}))

        first = publish_records_parallel(s3, "lab", records, max_workers=8)

        blob_keys = {key for bucket, key in s3.puts if bucket == "lab" and key.startswith("blobs/")}
        manifest_keys = {key for bucket, key in s3.puts if bucket == "lab" and key.startswith("records/")}
        self.assertEqual(len(first), 64)
        self.assertTrue(all(result["verified"] for result in first))
        self.assertEqual(len(blob_keys), 8)
        self.assertEqual(len(manifest_keys), 64)
        writes_after_first = len(s3.puts)

        resumed = publish_records_parallel(s3, "lab", records, max_workers=8)

        self.assertEqual(len(s3.puts), writes_after_first)
        self.assertTrue(all(result["blobs_uploaded"] == 0 for result in resumed))
        self.assertTrue(all(result["blobs_reused"] == 1 for result in resumed))
        self.assertTrue(all(result["verified"] for result in resumed))


if __name__ == "__main__":
    unittest.main()
