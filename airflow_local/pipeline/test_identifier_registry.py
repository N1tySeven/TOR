import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "DBD" / "src"))
from test_split_handoff import MemoryStore
try:
    import identifier_registry as registry
except ImportError:
    registry = None


def row(value, record, parent=""):
    return {"identifier_value": value, "source_record_id": record, "role": "fixture",
            "source_artifact_key": "fixture/rows.csv", "source_row": "2",
            "parent_identifier_value": parent}


class RegistryTest(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(registry, "common identifier registry not implemented")
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.store = MemoryStore()

    def publish(self, kind, source, rows):
        return registry.publish(self.store, kind, source, "2026-10", "rv1", rows)

    def test_union_keeps_strings_and_all_source_evidence(self):
        kind = "th.dbd.jp_no"
        self.publish(kind, "egp", [row("0953531000049", "P1")])
        self.publish(kind, "other", [row("0953531000049", "A1"), row("0100000000001", "A2")])
        # Another identifier authority must not appear in DBD input.
        self.publish("th.egp.dept_code", "other", [row("0806", "D1")])
        result = registry.select(self.store, kind, self.root)
        self.assertEqual(result["unique_count"], 2)
        self.assertEqual(result["observation_count"], 3)
        target = Path(result["directory"])
        with (target / "jp_no.csv").open(encoding="utf-8", newline="") as f:
            self.assertEqual([r["jp_no"] for r in csv.DictReader(f)], ["0100000000001", "0953531000049"])
        with (target / "provenance.csv").open(encoding="utf-8", newline="") as f:
            self.assertEqual({r["source_id"] for r in csv.DictReader(f)}, {"egp", "other"})
        writes = len(self.store.writes)
        self.publish(kind, "egp", [row("0953531000049", "P1")])
        self.assertEqual(len(self.store.writes), writes)

    def test_parent_relationship_and_strict_validation(self):
        self.publish("th.egp.sub_dept_code", "egp", [row("00110130041000000", "S1", "001101300")])
        self.publish("th.egp.sub_dept_code", "other", [row("00110130041000000", "S2", "001101300")])
        selected = registry.select(self.store, "th.egp.sub_dept_code", self.root)
        self.assertEqual(selected["unique_count"], 1)
        with (Path(selected["directory"]) / "relationships.csv").open(encoding="utf-8", newline="") as f:
            self.assertEqual(list(csv.DictReader(f)), [{"sub_dept_code": "00110130041000000",
                                                       "dept_code": "001101300"}])
        with self.assertRaises(ValueError):
            self.publish("th.egp.sub_dept_code", "bad", [row("123", "S3")])
        with self.assertRaises(ValueError):
            self.publish("th.dbd.jp_no", "bad", [row("123", "J1")])

    def test_only_ready_and_integrity_checked(self):
        kind = "th.egp.dept_code"
        one = self.publish(kind, "one", [row("0806", "D1")])
        two = self.publish(kind, "two", [row("0807", "D2")])
        marker = two["prefix"] + "_READY"
        saved = self.store.objects.pop(marker)
        self.assertEqual(registry.select(self.store, kind, self.root)["unique_count"], 1)
        self.store.objects[marker] = saved
        self.store.objects[two["prefix"]+"identifiers.csv"] = b"corrupt"
        with self.assertRaisesRegex(ValueError, "SHA|size|hash"):
            registry.select(self.store, kind, self.root)

    def test_dbd_generic_manifest_and_no_match_trace(self):
        from dbd_pipeline.inputs import build_input_provenance, read_input_ids
        self.publish("th.dbd.jp_no", "egp", [row("0953531000049", "P1")])
        self.publish("th.dbd.jp_no", "other", [row("0953531000049", "A1")])
        selected = registry.select(self.store, "th.dbd.jp_no", self.root)
        target = Path(selected["directory"])
        ids, report = read_input_ids(target / "jp_no.csv")
        p = build_input_provenance(target / "jp_no.csv", "2026-12-22", ids, report,
                                   input_manifest=target / "manifest.json")
        self.assertEqual(p["source_type"], "common_identifier_registry")
        self.assertEqual(len(p["registry_contributions"]), 2)
        from dbd_pipeline.registry_input import write_no_match_trace
        path = self.root / "miss.csv"
        trace = write_no_match_trace(target / "manifest.json", ids, path, p["registry_manifest_sha256"])
        self.assertEqual(trace["lookup_ids"], 1)
        self.assertEqual(trace["linked_observations"], 2)
        with path.open(encoding="utf-8-sig", newline="") as f:
            self.assertEqual({r["source_id"] for r in csv.DictReader(f)}, {"egp", "other"})
        (target / "provenance.csv").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "SHA|hash|size"):
            build_input_provenance(target / "jp_no.csv", "2026-12-22", ids, report,
                                   input_manifest=target / "manifest.json")

if __name__ == "__main__":
    unittest.main()
