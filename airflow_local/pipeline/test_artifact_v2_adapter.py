import hashlib
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from artifact_v2_adapter import from_source_record


class SourceRecordAdapterTests(unittest.TestCase):
    def test_thai_filename_is_preserved_without_using_it_as_role(self):
        body = b"fixture"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ประกาศราคากลาง.pdf"
            path.write_bytes(body)
            artifact = SimpleNamespace(artifact_id="art-1", logical_artifact_key=path.name,
                original_filename=path.name, storage_key="source/document",
                size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
            record = SimpleNamespace(source_id="rss", source_record_id="69012345678",
                partition_key="2026-12-29", record_version_id="rv-a1", record_type="announcement",
                partition_kind="logical_date", run_id="test", retrieved_at="2026-12-29T00:00:00Z",
                source_metadata={}, artifacts=(artifact,))
            manifest, _ = from_source_record(record, {path.name: path})
        self.assertEqual(manifest.artifacts[0].original_name, "ประกาศราคากลาง.pdf")
        self.assertEqual(manifest.artifacts[0].role, "source_artifact")

    def test_maps_dbd_like_record_and_keeps_tax_id_as_string(self):
        body = b"profile fixture"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profile.pdf"
            path.write_bytes(body)
            artifact = SimpleNamespace(
                artifact_id="art-profile", logical_artifact_key="profile.pdf",
                original_filename="profile.pdf", storage_key="raw/dbd/2026-12-29/0012345678901/profile.pdf",
                size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
            record = SimpleNamespace(source_id="dbd-datawarehouse", source_record_id="0012345678901",
                                     partition_key="2026-12-29", record_version_id="rv-a1",
                                     record_type="company_profile", partition_kind="logical_date",
                                     run_id="fixture-run", retrieved_at="2026-12-29T00:00:00Z",
                                     source_metadata={"checked_at": "2026-12-29"}, artifacts=(artifact,))
            manifest, content = from_source_record(record, {"profile.pdf": path},
                                                   entity_refs={"jp_no": "0012345678901"})
            actual = content["art-profile"].read_bytes()
        self.assertEqual(manifest.record_id, "0012345678901")
        self.assertEqual(manifest.source, "dbd-datawarehouse")
        self.assertEqual(manifest.artifacts[0].entity_refs["jp_no"], "0012345678901")
        self.assertEqual(manifest.metadata["source_metadata"]["checked_at"], "2026-12-29")
        self.assertEqual(actual, body)

    def test_integrity_mismatch_refuses_adapter_conversion(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x.pdf"
            path.write_bytes(b"changed")
            artifact = SimpleNamespace(artifact_id="art-x", logical_artifact_key="x.pdf",
                                       original_filename="x.pdf", storage_key="raw/x",
                                       size_bytes=1, sha256=hashlib.sha256(b"x").hexdigest())
            record = SimpleNamespace(source_id="rss", source_record_id="69012345678",
                                     partition_key="2569", record_version_id="rv-a1",
                                     record_type="project", partition_kind="logical_date",
                                     run_id="fixture-run", retrieved_at="2026-12-29T00:00:00Z",
                                     source_metadata={}, artifacts=(artifact,))
            with self.assertRaisesRegex(ValueError, "integrity mismatch"):
                from_source_record(record, {"x.pdf": path})


if __name__ == "__main__":
    unittest.main()
