from pathlib import Path
import shutil
import tempfile
import unittest

from EGP.batch_file_pipeline import test_cleaner as fixture
from EGP.batch_file_pipeline import monthly
from EGP.batch_file_pipeline.monthly import run_month, verify_download_name


class MonthlyTest(unittest.TestCase):
    def setUp(self):
        sample = fixture.CleanerTest()
        sample.setUp()
        self.addCleanup(sample.doCleanups)
        self.source = sample.source
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.raw = Path(temp.name) / "raw"
        self.clean = Path(temp.name) / "clean"
        self.collected = 0
        self.published = []

    def collect(self, stage, batch):
        self.collected += 1
        for path in self.source.glob("*.csv"):
            shutil.copyfile(path, stage / path.name)

    def publish(self, clean_dir):
        self.published.append(clean_dir)
        return {"status": "published" if len(self.published) == 1 else "already_complete"}

    def run_batch(self, **kwargs):
        options = {"collect": self.collect, "publish": self.publish, **kwargs}
        return run_month("256910", self.raw, self.clean, **options)

    def test_collect_clean_publish_and_skip_download_and_clean_on_rerun(self):
        first = self.run_batch()
        self.assertEqual(first["collection"], "downloaded")
        self.assertEqual(self.collected, 1)
        self.assertEqual(len(list((self.raw / "2026-10").glob("*.csv"))), 4)
        self.assertTrue((self.published[0] / "projects.csv").is_file())
        second = self.run_batch()
        self.assertEqual(self.collected, 1)
        self.assertEqual(second["cleaner"], "already_complete")
        self.assertEqual(second["minio"]["status"], "already_complete")

    def test_partial_bad_download_stops_before_clean_or_publish(self):
        def incomplete(stage, batch):
            path = next(self.source.glob("*.csv"))
            shutil.copyfile(path, stage / path.name)
        with self.assertRaisesRegex(ValueError, "Missing"):
            self.run_batch(collect=incomplete)
        self.assertFalse((self.raw / "2026-10").exists())
        self.assertFalse((self.clean / "2026-10").exists())
        self.assertEqual(self.published, [])

    def test_existing_local_files_and_failed_publish_do_not_trigger_download(self):
        def fail(_):
            raise RuntimeError("MinIO unavailable")
        with self.assertRaisesRegex(RuntimeError, "MinIO unavailable"):
            self.run_batch(existing_dir=self.source, publish=fail)
        result = self.run_batch()
        self.assertEqual(result["collection"], "already_cleaned")
        self.assertEqual(self.collected, 0)
        self.assertEqual(len(self.published), 1)

    def test_wrong_month_and_non_csv_are_refused(self):
        title = "ข้อมูลโครงการที่เสร็จสิ้นเรียบร้อยแล้ว"
        verify_download_name(title + "_256910.csv", title, "256910")
        for name in (title + "_256909.csv", title + "_256910.html", "../" + title + "_256910.csv"):
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    verify_download_name(name, title, "256910")

    def test_cached_raw_changed_refuses_publish(self):
        self.run_batch()
        next((self.raw / "2026-10").glob("*.csv")).write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "cache"):
            self.run_batch()
        self.assertEqual(self.collected, 1)
        self.assertEqual(len(self.published), 1)

    def test_interrupted_collection_keeps_stage_for_resume(self):
        def interrupted(stage, batch):
            path = next(self.source.glob("*.csv"))
            shutil.copyfile(path, stage / path.name)
            raise TimeoutError("interrupted")
        with self.assertRaises(TimeoutError):
            self.run_batch(collect=interrupted)
        self.assertFalse((self.raw / "2026-10").exists())
        self.assertEqual(len(list((self.raw / ".egp-download-256910").glob("*.csv"))), 1)

    def test_interrupted_download_resumes_verified_files_and_replaces_corruption(self):
        downloaded = []
        def collect(stage, batch, fail=False):
            for name in monthly.DOWNLOAD_ORDER:
                title = monthly.SOURCES[name][0]
                def fetch(part):
                    downloaded.append(name)
                    if fail and name == "contracts":
                        part.write_bytes(b"incomplete")
                        raise TimeoutError("simulated interruption")
                    shutil.copyfile(self.source / f"{title}_{batch}.csv", part)
                monthly.download_checkpointed(stage, batch, name, fetch)
        with self.assertRaisesRegex(TimeoutError, "simulated"):
            self.run_batch(collect=lambda stage, batch: collect(stage, batch, True))
        self.assertFalse((self.raw / "2026-10").exists())
        self.assertFalse((self.clean / "2026-10").exists())
        self.assertEqual(self.published, [])
        stage = self.raw / ".egp-download-256910"
        self.assertEqual(len(list(stage.glob("*.csv"))), 3)
        corrupt = stage / f"{monthly.SOURCES['coordinates'][0]}_256910.csv"
        corrupt.write_bytes(b"corrupt")
        result = self.run_batch(collect=collect)
        self.assertEqual(downloaded, ["completed_contracts", "coordinates", "bidders",
                                      "contracts", "coordinates", "contracts"])
        self.assertEqual(result["collection"], "downloaded")
        self.assertTrue((self.raw / "2026-10" / monthly.RECEIPT).is_file())
        self.assertEqual(len(list((self.raw / "2026-10").glob("*.csv"))), 4)
        self.assertEqual(len(self.published), 1)
