from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from rss_pipeline.feed import Live
from rss_pipeline.run import Fixtures, execute
from rss_pipeline.state import plan_queries, plan_subdept_queries
from storage.local_filesystem import LocalFilesystemSink


class RssPipelineTest(unittest.TestCase):
    def test_plan_subdept_queries_validation(self):
        qs = plan_subdept_queries(
            "2026-11-01",
            "001101300",
            ["0300400022", "150322000001", "00110130041000000"],
            ["15", "D0"],
        )
        self.assertEqual(len(qs), 6)
        self.assertEqual(qs[0]["dept_id"], "001101300")
        self.assertEqual(qs[0]["deptsub_id"], "0300400022")
        with self.assertRaises(ValueError):
            plan_subdept_queries("2026-11-01", "0304", ["123"], ["15"])

    def test_live_feed_uses_deptsub_id_and_separate_pacing(self):
        live = Live(rss_interval=2.5, doc_interval=0.5)
        resp = MagicMock()
        resp.is_redirect = False
        resp.status_code = 200
        resp.iter_content.return_value = [b"<rss><channel></channel></rss>"]
        resp.__enter__.return_value = resp
        resp.__exit__.return_value = False

        with patch.object(live.session, "get", return_value=resp) as mock_get, patch(
            "rss_pipeline.feed.time.sleep"
        ):
            live.feed(
                {
                    "day": "2026-11-01",
                    "dept_id": "0304",
                    "deptsub_id": "0300400022",
                    "type": "15",
                    "method": "",
                }
            )
            sub_url = mock_get.call_args_list[0][0][0]
            self.assertIn("deptsubId=0300400022", sub_url)
            self.assertNotIn("deptId=", sub_url)
            self.assertGreater(live.next_rss, 0.0)
            self.assertEqual(live.next_doc, 0.0)

            live.feed(
                {
                    "day": "2026-11-01",
                    "dept_id": "0304",
                    "deptsub_id": "",
                    "type": "15",
                    "method": "",
                }
            )
            dept_url = mock_get.call_args_list[1][0][0]
            self.assertIn("deptId=0304", dept_url)
            self.assertNotIn("deptsubId=", dept_url)

            live.get("https://process.gprocurement.go.th/demo.pdf")
            self.assertGreater(live.next_doc, 0.0)

    def test_subdept_drilldown_dedupes_and_improves_coverage(self):
        class DrilldownFixtures(Fixtures):
            def feed(self, q):
                if q["deptsub_id"] == "":
                    return (
                        b"<rss><channel><countbyday>3</countbyday>"
                        b"<item><guid>g-1</guid><title>T1</title>"
                        b"<description>69999999991 D1</description>"
                        b"<link>https://process.gprocurement.go.th/demo</link></item>"
                        b"</channel></rss>"
                    )
                if q["deptsub_id"] == "0300400022":
                    return (
                        b"<rss><channel><countbyday>2</countbyday>"
                        b"<item><guid>g-1</guid><title>T1</title>"
                        b"<description>69999999991 D1</description>"
                        b"<link>https://process.gprocurement.go.th/demo</link></item>"
                        b"<item><guid>g-2</guid><title>T2</title>"
                        b"<description>69999999992 D2</description>"
                        b"<link>https://process.gprocurement.go.th/demo</link></item>"
                        b"</channel></rss>"
                    )
                if q["deptsub_id"] == "0300400023":
                    return (
                        b"<rss><channel><countbyday>1</countbyday>"
                        b"<item><guid>g-3</guid><title>T3</title>"
                        b"<description>69999999993 D3</description>"
                        b"<link>https://process.gprocurement.go.th/demo</link></item>"
                        b"</channel></rss>"
                    )
                raise AssertionError(f"unexpected query: {q}")

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            root = Path(tmp)
            queries = plan_queries("2026-11-01", ["0304"], ["15"])
            sink = LocalFilesystemSink(root / "sink")
            result = execute(
                root / "collector",
                queries,
                DrilldownFixtures(),
                sink,
                subdepts_by_dept={"0304": ["0300400022", "0300400023"]},
            )
            self.assertEqual(result["drilled_down_queries"], 1)
            self.assertEqual(result["announcements"], 3)
            self.assertEqual(result["submitted"], 3)


if __name__ == "__main__":
    unittest.main()
