import unittest

from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key


class ArtifactV2Tests(unittest.TestCase):
    def test_blob_key_is_content_addressed_and_record_key_keeps_source_identity(self):
        sha = "a" * 64
        self.assertEqual(blob_key(sha), f"blobs/sha256/aa/{sha}")
        self.assertEqual(record_key("rss", "2569", "69012345678", "v1"),
                         "records/rss/2569/69012345678/v1/manifest.json")

    def test_manifest_keeps_occurrences_and_optional_entity_link(self):
        entry = ArtifactEntry(
            occurrence_id="notice-1-pdf", role="source_artifact", original_name="a.pdf",
            source_locator="https://fixture.invalid/a.pdf", size_bytes=3,
            sha256="a" * 64, blob_key=blob_key("a" * 64), entity_refs={"jp_no": "0012345678901"},
        )
        manifest = RecordManifest(
            source="rss", partition="2569", record_id="69012345678", version="v1",
            artifacts=(entry,),
        )
        data = manifest.to_dict()
        self.assertEqual(data["schema_version"], "2.0")
        self.assertEqual(data["artifacts"][0]["entity_refs"]["jp_no"], "0012345678901")
        self.assertEqual(data["artifacts"][0]["original_name"], "a.pdf")

    def test_rejects_invalid_hash_and_empty_identity(self):
        with self.assertRaises(ValueError):
            blob_key("not-a-sha")
        with self.assertRaises(ValueError):
            record_key("rss", "2569", "", "v1")

    def test_accepts_thai_filename_but_rejects_path_traversal(self):
        entry = ArtifactEntry("notice-1", "source_artifact", "ประกาศราคากลาง.pdf", "fixture://x",
                              0, "a" * 64, blob_key("a" * 64))
        self.assertEqual(entry.original_name, "ประกาศราคากลาง.pdf")
        with self.assertRaises(ValueError):
            ArtifactEntry("notice-2", "source_artifact", "../secret.pdf", "fixture://x",
                          0, "a" * 64, blob_key("a" * 64))


if __name__ == "__main__":
    unittest.main()
