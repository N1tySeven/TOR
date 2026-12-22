import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from EGP.batch_file_pipeline import catalog_update, test_cleaner
from EGP.batch_file_pipeline.test_catalog_update import CatalogFixture, Store
from EGP.batch_file_pipeline.cleaner import prepare_batch
try:
    import split_handoff as handoff
except ImportError:
    handoff = None


class MemoryStore(Store):
    bucket = "egp-split-test"
    def read(self, key):
        return self.objects[key]
    def keys(self):
        return list(self.objects)
    def download(self, key, path):
        path.write_bytes(self.read(key))


class SplitHandoffTest(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(handoff, "split MinIO handoff not implemented")
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        sample = test_cleaner.CleanerTest()
        sample.setUp()
        self.addCleanup(sample.doCleanups)
        self.catalog = CatalogFixture(sample.source)
        self.store = MemoryStore()

    def revision(self, run):
        selected = catalog_update.collect_revision(self.root, run, self.catalog)
        clean, _ = prepare_batch(catalog_update.raw_dir(self.root, selected),
                                 catalog_update.clean_dir(self.root, selected).parent, selected["source_batch"])
        return selected, clean

    def test_publish_handoff_is_complete_and_idempotent(self):
        selected, clean = self.revision("one")
        result = handoff.publish(clean, self.store)
        self.assertEqual(result["uploaded"], 10)
        self.assertEqual(result["status"], "published")
        self.assertTrue(self.store.writes[-1].endswith("/_READY"))
        self.assertEqual(handoff.publish(clean, self.store)["uploaded"], 0)
        snapshots = handoff.discover(self.store)
        self.assertEqual(len(snapshots), 1)
        self.assertEqual(snapshots[0]["manifest"]["catalog_revision"], selected["revision"])
        local = self.root / "consumer"
        handoff.materialize(self.store, snapshots[0], local, ("jp_no.csv", "dept_code.csv", "contracts.csv", "bidders.csv"))
        self.assertEqual((local / "jp_no.csv").read_bytes(), (clean / "jp_no.csv").read_bytes())
        self.assertEqual((local / "manifest.json").read_bytes(), (clean / "manifest.json").read_bytes())
        self.assertEqual(handoff.union_departments(self.store, snapshots), ["0030"])

    def test_incomplete_revision_not_visible_and_corrupt_commit_rejected(self):
        first, clean = self.revision("one")
        ready = handoff.publish(clean, self.store)
        catalog_update.mark_published(self.root, "one", ready)
        self.catalog.snapshot["bidders"] = "2026-11-14"
        second, clean = self.revision("two")
        result = handoff.publish(clean, self.store)
        marker = result["prefix"] + "_READY"
        marker_data = self.store.objects.pop(marker)
        self.assertEqual(len(handoff.discover(self.store)), 1)
        self.store.objects[marker] = marker_data
        snapshots = handoff.discover(self.store)
        self.assertEqual(len(snapshots), 2)
        self.store.objects[result["prefix"] + "jp_no.csv"] = b"corrupt"
        with self.assertRaisesRegex(ValueError, "hash|SHA|size"):
            handoff.materialize(self.store, snapshots[-1], self.root / "corrupt", ("jp_no.csv",))

if __name__ == "__main__":
    unittest.main()
