import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from EGP.batch_file_pipeline.publish_minio import publish_batch


class MemoryStore:
    """Boundary double: objects are immutable; existing content can be inspected."""

    def __init__(self):
        self.objects = {}
        self.writes = []

    def sha256(self, key):
        if key in self.objects:
            return hashlib.sha256(self.objects[key]).hexdigest()
        return None

    def put(self, key, source, content_type):
        if key in self.objects:
            raise AssertionError(f"unexpected overwrite of {key}")
        self.objects[key] = source.read_bytes() if isinstance(source, Path) else source
        self.writes.append(key)


class PublishTest(unittest.TestCase):
    prefix = "cleaned/egp-batch/2026-10/"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        outputs = {}
        for stem in ("projects", "contracts", "bidders", "coordinates",
                     "completed_contracts", "jp_no", "dept_code", "quality_issues"):
            name = stem + ".csv"
            payload = f"{stem}\nvalue\n".encode()
            (self.path / name).write_bytes(payload)
            outputs[name] = {"rows": 1, "sha256": hashlib.sha256(payload).hexdigest()}
        (self.path / "manifest.json").write_text(json.dumps({
            "schema": "egp-batch-clean-v1", "source_batch": "256910",
            "batch_month": "2026-10", "inputs": {}, "input_rows": {},
            "output_files": outputs,
        }), encoding="utf-8")
        self.store = MemoryStore()

    def test_only_cleaned_tables_publish_then_manifest_and_rerun_writes_nothing(self):
        first = publish_batch(self.path, self.store)
        names = {"projects.csv", "contracts.csv", "bidders.csv", "coordinates.csv",
                 "completed_contracts.csv", "manifest.json"}
        self.assertEqual(set(self.store.objects), {self.prefix + name for name in names})
        self.assertEqual(self.store.writes[-1], self.prefix + "manifest.json")
        manifest = json.loads(self.store.objects[self.prefix + "manifest.json"])
        self.assertEqual(len(manifest["objects"]), 5)
        self.assertEqual(first["uploaded"], 6)
        self.store.writes.clear()
        second = publish_batch(self.path, self.store)
        self.assertEqual(second["status"], "already_complete")
        self.assertEqual(second["uploaded"], 0)
        self.assertEqual(self.store.writes, [])

    def test_incomplete_publication_resumes_matching_objects(self):
        key = self.prefix + "projects.csv"
        self.store.objects[key] = (self.path / "projects.csv").read_bytes()
        self.assertEqual(publish_batch(self.path, self.store)["uploaded"], 5)
        self.assertNotIn(key, self.store.writes)

    def test_conflict_or_missing_complete_object_does_not_write(self):
        key = self.prefix + "projects.csv"
        self.store.objects[key] = b"conflict"
        with self.assertRaisesRegex(ValueError, "conflict"):
            publish_batch(self.path, self.store)
        self.assertEqual(self.store.writes, [])
        self.store.objects.clear()
        publish_batch(self.path, self.store)
        self.store.writes.clear()
        del self.store.objects[key]
        with self.assertRaisesRegex(ValueError, "missing"):
            publish_batch(self.path, self.store)
        self.assertEqual(self.store.writes, [])

    def test_local_hash_mismatch_stops_before_remote_write(self):
        (self.path / "projects.csv").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            publish_batch(self.path, self.store)
        self.assertEqual(self.store.writes, [])

    def test_identical_cleaner_manifest_with_different_line_endings_reuses_batch(self):
        path = self.path / "manifest.json"
        manifest = json.loads(path.read_bytes())
        lf = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
        with self.subTest("Windows to Linux"):
            path.write_bytes(lf.replace(b"\n", b"\r\n"))
            publish_batch(self.path, self.store)
            self.store.writes.clear()
            path.write_bytes(lf)
            self.assertEqual(publish_batch(self.path, self.store)["uploaded"], 0)
            self.assertEqual(self.store.writes, [])
        with self.subTest("Linux to Windows"):
            self.store = MemoryStore()
            publish_batch(self.path, self.store)
            self.store.writes.clear()
            path.write_bytes(lf.replace(b"\n", b"\r\n"))
            self.assertEqual(publish_batch(self.path, self.store)["uploaded"], 0)
            self.assertEqual(self.store.writes, [])
        manifest["input_rows"] = {"contracts": 2}
        path.write_bytes(json.dumps(manifest, indent=2).encode("utf-8"))
        with self.assertRaisesRegex(ValueError, "Remote manifest conflict"):
            publish_batch(self.path, self.store)
        self.assertEqual(self.store.writes, [])


if __name__ == "__main__":
    unittest.main()
