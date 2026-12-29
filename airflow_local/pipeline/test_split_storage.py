"""Routing tests use synthetic credentials and never access S3."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from split_storage import resolve
from split_runner import RegistryBatch, config
from pipeline_runner import minio_config


class RoutingTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.remote = self.root / ".env"
        self.local = self.root / "minio.env"
        self.local.write_text("MINIO_ACCESS_KEY=fixture-id\nMINIO_SECRET_KEY=local-key\n", encoding="utf-8")
        self.settings = ("MINIO_ACCESS_KEY=live-id\nMINIO_SECRET_KEY=remote-key\n"
                         "MINIO_CONSOLE=http://silo.invalid:39001\n")
        self.remote.write_text(self.settings + "MINIO_ENDPOINT=http://silo.invalid:39000/\n", encoding="utf-8-sig")
        self.env = dict(PIPELINE_MINIO_ENV=str(self.local), PIPELINE_MINIO_ENDPOINT="minio:9000",
                        PIPELINE_SILO_ENV=str(self.remote), SPLIT_ALLOW_LIVE="true",
                        PIPELINE_RUNTIME=str(self.root), SPLIT_DAY="2026-12-22", SPLIT_RUN_ID="test")
        p = patch.dict(os.environ, self.env, clear=True)
        p.start()
        self.addCleanup(p.stop)

    def test_live_routes_registry_and_dbd_without_local_config(self):
        self.local.unlink()
        os.environ.update(SPLIT_MODE="live", SPLIT_NAMESPACE="live-egp")
        root, _, day, _, handoff, client, target = config()
        self.assertEqual((handoff.bucket, target.registry, target.dbd, target.rss),
                         ("egp-batch-cleaned", "identifier-registry", "dbd-raw", "egp-rss-raw"))
        self.assertIs(handoff.client, client)
        self.assertIn("silo", root.parts)
        self.assertNotIn("remote-key", repr(target))
        batch = RegistryBatch(root, day, 1, "a"*64, self.root)
        cfg = minio_config(batch, target.dbd, target=target)
        self.assertEqual(cfg["storage"], dict(backend="minio", endpoint="silo.invalid:39000",
                                              secure=False, bucket="dbd-raw"))
        self.assertEqual(cfg["credentials"]["MINIO_ACCESS_KEY"], "live-id")
        self.remote.write_text(self.settings + "MINIO_ENDPOINT=https://silo.invalid:9443", encoding="utf-8")
        *_, tls = config()
        self.assertTrue(minio_config(batch, tls.dbd, target=tls)["storage"]["secure"])

    def test_fixture_never_needs_silo(self):
        self.remote.unlink()
        os.environ.update(SPLIT_MODE="fixture", SPLIT_NAMESPACE="fixture-lab")
        root, _, _, _, _, _, t = config()
        self.assertEqual(root, self.root / "split-dags" / "fixture-lab")
        self.assertEqual(t.endpoint, "minio:9000")
        self.assertEqual(t.credentials["MINIO_ACCESS_KEY"], "fixture-id")
        self.assertEqual((t.egp, t.registry, t.dbd, t.rss),
                         ("egp-split-test-fixture-lab", "common-identifiers-test-fixture-lab",
                          "dbd-split-test-fixture-lab", "rss-split-test-fixture-lab"))
        os.environ["PIPELINE_MINIO_ENDPOINT"] = "silo.invalid:39000"
        with self.assertRaises(ValueError):
            config()

    def test_reject_cross_mode_and_missing_credentials(self):
        for mode, name in [("live", "fixture-lab"), ("fixture", "live-egp"), ("other", "other-lab")]:
            with self.assertRaises(ValueError):
                resolve(mode, name)
        os.environ["SPLIT_ALLOW_LIVE"] = "false"
        with self.assertRaises(ValueError):
            resolve("live", "live-egp")
        os.environ["SPLIT_ALLOW_LIVE"] = "true"
        self.remote.write_text("MINIO_ENDPOINT=https://silo.invalid", encoding="utf-8")
        with self.assertRaises(ValueError):
            resolve("live", "live-egp")
        self.remote.unlink()
        with self.assertRaises(ValueError):
            resolve("live", "live-egp")

    def test_reject_wrong_api(self):
        for url in ["", "minio:9000", "http://minio:9000", "http://silo.invalid:39001",
                    "https://u:p@silo.invalid", "http://silo.invalid/bucket", "ftp://silo.invalid"]:
            with self.subTest(url=url):
                self.remote.write_text(self.settings + "MINIO_ENDPOINT=" + url, encoding="utf-8")
                with self.assertRaises(ValueError):
                    resolve("live", "live-egp")


if __name__ == "__main__":
    unittest.main()
