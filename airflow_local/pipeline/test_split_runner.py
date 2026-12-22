from pathlib import Path
import sys
import unittest
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
try:
    from split_runner import rss_jobs
except ImportError:
    rss_jobs = None


class SplitRunnerTest(unittest.TestCase):
    def test_daily_and_historical_budgets_and_new_department(self):
        self.assertIsNotNone(rss_jobs, "RSS independent work queue missing")
        done = {("2026-12-20", "0806", "15"), ("2026-12-22", "0806", "15")}
        jobs = rss_jobs("2026-12-22", "2026-12-20", ["0806", "0807"], ["15", "D0"], done, 2, 2)
        self.assertEqual(jobs, [("2026-12-22", "0806", "D0"), ("2026-12-22", "0807", "15"),
                                ("2026-12-20", "0806", "D0"), ("2026-12-20", "0807", "15")])

if __name__ == "__main__":
    unittest.main()
