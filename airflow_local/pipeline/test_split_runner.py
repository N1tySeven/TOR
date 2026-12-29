from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "DBD" / "src"))
try:
    from split_runner import pin, rss_jobs, rss_selected_departments
    import identifier_registry as registry
    from test_split_handoff import MemoryStore
except ImportError:
    rss_jobs = None
    pin = None


class SplitRunnerTest(unittest.TestCase):
    def test_daily_and_historical_budgets_and_new_department(self):
        self.assertIsNotNone(rss_jobs, "RSS independent work queue missing")
        done = {("2026-12-20", "0806", "15"), ("2026-12-22", "0806", "15")}
        jobs = rss_jobs("2026-12-22", "2026-12-20", ["0806", "0807"], ["15", "D0"], done, 2, 2)
        self.assertEqual(jobs, [("2026-12-22", "0806", "D0"), ("2026-12-22", "0807", "15"),
                                ("2026-12-20", "0806", "D0"), ("2026-12-20", "0807", "15")])

    def test_rss_jobs_newest_first_and_high_limits(self):
        jobs = rss_jobs(
            "2026-12-22", "2026-12-20", ["0806"], ["15", "D0"], set(), 600, 600, newest_first=True
        )
        self.assertEqual(
            jobs,
            [
                ("2026-12-22", "0806", "15"),
                ("2026-12-22", "0806", "D0"),
                ("2026-12-21", "0806", "15"),
                ("2026-12-21", "0806", "D0"),
                ("2026-12-20", "0806", "15"),
                ("2026-12-20", "0806", "D0"),
            ],
        )

    def test_rss_department_filter_cannot_add_unpinned_sources(self):
        pinned = ["0101", "1503", "1607"]
        self.assertEqual(rss_selected_departments(pinned, "1503"), ["1503"])
        self.assertEqual(rss_selected_departments(pinned, "1607,1503"), ["1503", "1607"])
        self.assertEqual(rss_selected_departments(pinned, ""), pinned)
        for value in ("9999", "1503,9999", "1503,1503", "1503,,1607", "all"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                rss_selected_departments(pinned, value)

    def test_rss_pin_includes_sub_departments(self):
        self.assertIsNotNone(pin)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            store = MemoryStore()
            registry.publish(
                store,
                registry.DEPT,
                "egp",
                "2026-10",
                "rv1",
                [{
                    "identifier_value": "0304",
                    "source_record_id": "P1",
                    "source_artifact_key": "egp/projects.csv",
                    "source_row": "2",
                    "role": "department",
                }],
            )
            registry.publish(
                store,
                registry.SUB,
                "egp",
                "2026-10",
                "rv1",
                [{
                    "identifier_value": "0300400022",
                    "parent_identifier_value": "0304",
                    "source_record_id": "P1",
                    "source_artifact_key": "egp/projects.csv",
                    "source_row": "2",
                    "role": "department",
                }],
            )
            pinned = pin(root, "rss", "rss_pipeline:manual__1", store)
            self.assertEqual(pinned["departments"], ["0304"])
            self.assertEqual(pinned["sub_departments"], {"0304": ["0300400022"]})
            self.assertIsNotNone(pinned["sub_selection"])

if __name__ == "__main__":
    unittest.main()
