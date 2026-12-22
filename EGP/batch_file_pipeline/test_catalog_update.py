import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from EGP.batch_file_pipeline import monthly, test_cleaner as fixture
from EGP.batch_file_pipeline.cleaner import SOURCES, prepare_batch
from EGP.batch_file_pipeline.publish_minio import publish_batch

try:
    from EGP.batch_file_pipeline import catalog_update as update
except ImportError:
    update = None


class CatalogFixture:
    def __init__(self, source):
        self.source = source
        self.snapshot = dict.fromkeys(SOURCES, "2026-11-13")
        self.batch = "256910"
        self.overrides = {}
        self.calls = []
        self.fail = None
        self.changing = False

    def dates(self):
        return dict(self.snapshot)

    def fetch(self, name, part):
        self.calls.append(name)
        if name == self.fail:
            part.write_bytes(b"partial")
            raise TimeoutError("fixture interruption")
        title = SOURCES[name][0]
        shutil.copyfile(self.source / f"{title}_256910.csv", part)
        if name in self.overrides:
            text = part.read_text(encoding="utf-8-sig").replace(*self.overrides[name])
            part.write_text(text, encoding="utf-8-sig")
        if self.changing:
            self.snapshot[name] = "2026-12-31"
        batch = self.batch.get(name, "256910") if isinstance(self.batch, dict) else self.batch
        return f"{title}_{batch}.csv"


class Store:
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.fail = False

    def sha256(self, key):
        value = self.objects.get(key)
        return hashlib.sha256(value).hexdigest() if value is not None else None

    def put(self, key, source, content_type):
        if self.fail:
            raise OSError("fixture ingestion interrupted")
        self.objects[key] = source.read_bytes() if isinstance(source, Path) else source
        self.writes.append(key)


class CatalogUpdateTest(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(update, "catalog date/update gate has not been implemented")
        sample = fixture.CleanerTest()
        sample.setUp()
        self.addCleanup(sample.doCleanups)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.catalog = CatalogFixture(sample.source)
        self.store = Store()

    def collect(self, run):
        return update.collect_revision(self.root, run, self.catalog)

    def publish(self, run, chosen):
        raw = update.raw_dir(self.root, chosen)
        clean, _ = prepare_batch(raw, update.clean_dir(self.root, chosen).parent,
                                 chosen["source_batch"])
        result = publish_batch(clean, self.store)
        update.mark_published(self.root, run, result)
        return result

    def test_initial_unchanged_and_one_file_update(self):
        first = self.collect("first")
        self.assertEqual(self.catalog.calls, ["completed_contracts", "coordinates", "bidders", "contracts"])
        self.assertEqual(first["status"], "downloaded")
        self.assertFalse((self.root / "egp-catalog" / "published.json").exists())
        original = self.publish("first", first)
        saved = dict(self.store.objects)
        self.catalog.calls.clear()
        same = self.collect("same")
        self.assertEqual(self.catalog.calls, [])
        self.assertEqual(same["revision"], first["revision"])
        self.assertEqual(same["status"], "unchanged")
        self.assertEqual(self.publish("same", same)["uploaded"], 0)
        self.assertEqual(saved, self.store.objects)
        self.catalog.snapshot["bidders"] = "2026-11-14"
        self.catalog.overrides["bidders"] = ("390.00", "391.00")
        revised = self.collect("revised")
        self.assertEqual(self.catalog.calls, ["bidders"])
        self.assertNotEqual(first["revision"], revised["revision"])
        second = self.publish("revised", revised)
        self.assertNotEqual(original["prefix"], second["prefix"])
        self.assertEqual(second["uploaded"], 6)
        self.assertTrue(all(self.store.objects[k] == v for k, v in saved.items()))
        self.assertEqual(len(self.store.objects), 12)
        self.assertEqual(update.read_selection(self.root, "first")["revision"], first["revision"])

    def test_new_month_collects_every_file_even_if_one_date_changed(self):
        first = self.collect("first")
        self.publish("first", first)
        self.catalog.calls.clear()
        self.catalog.snapshot["bidders"] = "2026-12-15"
        self.catalog.batch = "256911"
        new = self.collect("new")
        self.assertEqual(new["source_batch"], "256911")
        self.assertEqual(set(self.catalog.calls), set(SOURCES))
        self.assertEqual(len(self.catalog.calls), 4)
        self.publish("new", new)

    def test_interruption_resumes_and_ingestion_failure_does_not_advance(self):
        first = self.collect("first")
        self.publish("first", first)
        self.catalog.calls.clear()
        self.catalog.snapshot["bidders"] = "2026-11-14"
        self.catalog.snapshot["contracts"] = "2026-11-14"
        self.catalog.fail = "contracts"
        with self.assertRaises(TimeoutError):
            self.collect("failed")
        self.assertEqual(self.catalog.calls, ["bidders", "contracts"])
        published = self.root / "egp-catalog" / "published.json"
        self.assertEqual(json.loads(published.read_text(encoding="utf-8"))["revision"], first["revision"])
        self.catalog.calls.clear()
        self.catalog.fail = None
        chosen = self.collect("resume")
        self.assertEqual(self.catalog.calls, ["contracts"])
        self.store.fail = True
        with self.assertRaises(OSError):
            self.publish("resume", chosen)
        self.assertEqual(json.loads(published.read_text(encoding="utf-8"))["revision"], first["revision"])
        self.store.fail = False
        self.publish("resume", chosen)
        self.assertEqual(json.loads(published.read_text(encoding="utf-8"))["revision"], chosen["revision"])

    def test_mixed_month_and_catalog_change_fail_closed(self):
        self.catalog.batch = {"contracts": "256911"}
        with self.assertRaisesRegex(ValueError, "month|batch"):
            self.collect("mixed")
        self.assertFalse((self.root / "egp-catalog" / "published.json").exists())
        # Same portal dates can remain while staggered file uploads finish.
        self.catalog.calls.clear()
        self.catalog.batch = "256911"
        recovered = self.collect("mixed-recovered")
        self.assertEqual(recovered["source_batch"], "256911")
        self.assertEqual(len(self.catalog.calls), 4)
        self.catalog.batch = "256910"
        self.catalog.snapshot = dict.fromkeys(SOURCES, "2026-11-14")
        self.catalog.changing = True
        with self.assertRaisesRegex(ValueError, "catalog|date"):
            self.collect("changed-during-download")
        self.assertFalse((self.root / "egp-catalog" / "published.json").exists())

    def test_missing_date_does_not_treat_catalog_as_unchanged(self):
        self.catalog.snapshot.pop("bidders")
        with self.assertRaises(ValueError):
            self.collect("missing")
        self.assertEqual(self.catalog.calls, [])

    def test_corrupt_published_snapshot_cannot_be_reused(self):
        first = self.collect("first")
        self.publish("first", first)
        raw = update.raw_dir(self.root, first)
        next(raw.glob("*.csv")).write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "hash|receipt|snapshot"):
            self.collect("corrupt")

if __name__ == "__main__":
    unittest.main()
