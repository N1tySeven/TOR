"""Prove that all Airflow branches consume the revision selected for their run."""
from datetime import date
import json
from pathlib import Path
import sys
import shutil
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import pipeline_runner as runner
from rss_runner import command_for
from EGP.batch_file_pipeline import catalog_update as update
from EGP.batch_file_pipeline.test_catalog_update import CatalogFixture, Store
from EGP.batch_file_pipeline import test_cleaner
from EGP.batch_file_pipeline.publish_minio import publish_batch


class CatalogRunnerTest(unittest.TestCase):
    def setUp(self):
        fixture = test_cleaner.CleanerTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.catalog = CatalogFixture(fixture.source)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store = Store()

    def scenario(self, run_id, day):
        batch = runner.Batch(self.root, "256910", day, 10)
        runner.collect_catalog(batch, run_id, self.catalog)
        resolved = runner.resolve_catalog_batch(batch, run_id)
        runner.clean_csv(resolved, False)
        result = publish_batch(resolved.clean, self.store)
        update.mark_published(self.root, run_id, result)
        return resolved, result

    def test_catalog_revision_pins_clean_dbd_and_rss_across_runs(self):
        self.assertTrue(hasattr(runner, "collect_catalog"), "runner still bypasses catalog")
        first, result = self.scenario("first", "2026-12-22")
        self.catalog.calls.clear()
        same, second = self.scenario("same", "2026-12-23")
        self.assertEqual(self.catalog.calls, [])
        self.assertEqual(second["uploaded"], 0)
        self.assertEqual(same.clean, first.clean)
        self.assertEqual(same.registry, first.registry)
        self.assertNotEqual(same.dbd, first.dbd)  # another daily new-mode attempt
        cmd = command_for("live", self.root, same.month, same.date, "0030", "15,D0", "resume",
                          clean_dir=same.clean)
        selection = Path(cmd[cmd.index("--dept-csv") + 1]).with_name("selection.json")
        self.assertEqual(json.loads(selection.read_text(encoding="utf-8"))["catalog_revision"], same.revision)
        self.catalog.snapshot["bidders"] = "2026-11-14"
        self.catalog.batch = "256911"
        new, third = self.scenario("new", "2026-12-23")
        self.assertEqual(new.code, "256911")
        self.assertEqual(new.month, "2026-11")
        self.assertNotEqual(new.clean, same.clean)
        self.assertNotEqual(new.dbd, same.dbd)
        self.assertEqual(third["uploaded"], 6)
        self.assertEqual(runner.resolve_catalog_batch(first, "first").clean, first.clean)

    def test_prior_unpublished_dbd_blocks_new_run_and_misses_are_revision_scoped(self):
        first, _ = self.scenario("first", "2026-12-22")
        later = runner.Batch(self.root, first.code, "2026-12-23", 10, first.revision)
        first.dbd.mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, "unpublished"):
            runner.catalog_dbd_history(later)
        (first.dbd / "ingestion-complete.json").write_text(json.dumps({
            "catalog_revision": first.revision, "date": first.date,
            "status": "published", "no_match_tax_ids": ["0000000000001"]
        }), encoding="utf-8")
        self.assertEqual(runner.catalog_dbd_history(later), {"0000000000001"})
        other = runner.Batch(self.root, first.code, later.date, 10, "a" * 64)
        self.assertEqual(runner.catalog_dbd_history(other), set())

    def test_valid_but_wrong_raw_revision_is_refused_before_cleaner(self):
        first, _ = self.scenario("first", "2026-12-22")
        self.catalog.snapshot["bidders"] = "2026-11-14"
        neutral = runner.Batch(self.root, first.code, "2026-12-23", 10)
        runner.collect_catalog(neutral, "new", self.catalog)
        new = runner.resolve_catalog_batch(neutral, "new")
        shutil.copytree(first.raw, new.raw, dirs_exist_ok=True)
        with self.assertRaisesRegex(ValueError, "revision"):
            runner.clean_csv(new, False)
        self.assertFalse(new.clean.exists())

if __name__ == "__main__":
    unittest.main()
