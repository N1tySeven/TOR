from pathlib import Path
from datetime import datetime
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from http.client import RemoteDisconnected
import requests
from urllib3.exceptions import ProtocolError

from rss_pipeline.feed import ICT, Live, Pause
from rss_pipeline.run import Fixtures, execute
from rss_pipeline.state import plan_queries, plan_subdept_queries
from storage.local_filesystem import LocalFilesystemSink


class RssPipelineTest(unittest.TestCase):
    def test_live_e2e_waits_for_429_before_retrying(self):
        live = Live(wait_on_429=True)
        limited = MagicMock(is_redirect=False, status_code=429, headers={'Retry-After': '240'})
        limited.__enter__.return_value = limited
        success = MagicMock(is_redirect=False, status_code=200)
        success.iter_content.return_value = [b'<rss><channel/></rss>']
        success.__enter__.return_value = success
        with patch.object(live.session, 'get', side_effect=[limited, success]) as transport, \
             patch('rss_pipeline.feed.time.sleep') as sleep, \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
            result = live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        self.assertEqual(result, b'<rss><channel/></rss>')
        self.assertEqual(transport.call_count, 2)
        self.assertIn(240, [call.args[0] for call in sleep.call_args_list])

    def test_live_e2e_stops_after_repeated_429(self):
        live = Live(wait_on_429=True)
        limited = MagicMock(is_redirect=False, status_code=429, headers={})
        limited.__enter__.return_value = limited
        with patch.object(live.session, 'get', return_value=limited) as transport, \
             patch('rss_pipeline.feed.time.sleep') as sleep, \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
            with self.assertRaises(Pause):
                live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        self.assertEqual(transport.call_count, 6)
        self.assertTrue(all(delay in [call.args[0] for call in sleep.call_args_list]
                            for delay in (180, 360, 720, 1440, 2880)))

    def test_live_e2e_never_requests_during_closed_window(self):
        live = Live(wait_on_429=True)
        with patch.object(live.session, 'get') as transport, \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 9, 0, tzinfo=ICT)
            with self.assertRaises(Pause):
                live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        transport.assert_not_called()

    def test_remote_disconnection_retries_and_returns_feed(self):
        live = Live()
        response = MagicMock()
        response.is_redirect = False
        response.status_code = 200
        response.iter_content.return_value = [b'<rss><channel/></rss>']
        response.__enter__.return_value = response
        failure = requests.ConnectionError(ProtocolError('connection aborted', RemoteDisconnected('closed')))
        with patch.object(live.session, 'get', side_effect=[failure, response]) as transport, \
             patch('rss_pipeline.feed.time.sleep'), \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
            result = live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        self.assertEqual(result, b'<rss><channel/></rss>')
        self.assertEqual(transport.call_count, 2)

    def test_remote_disconnection_retries_are_bounded(self):
        live = Live()
        failure = requests.ConnectionError(ProtocolError('aborted', RemoteDisconnected('closed')))
        with patch.object(live.session, 'get', side_effect=failure) as transport, \
             patch('rss_pipeline.feed.time.sleep'), \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
            with self.assertRaises(requests.ConnectionError):
                live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        self.assertEqual(transport.call_count, 4)

    def test_http_429_is_not_retried_as_disconnect(self):
        live = Live()
        response = MagicMock()
        response.is_redirect = False
        response.status_code = 429
        response.headers = {}
        response.__enter__.return_value = response
        with patch.object(live.session, 'get', return_value=response) as transport, \
             patch('rss_pipeline.feed.time.sleep'), \
             patch('rss_pipeline.feed.datetime', wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
            with self.assertRaises(Pause):
                live.feed({'day': '2026-12-29', 'dept_id': '0304', 'type': '15'})
        self.assertEqual(transport.call_count, 1)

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

        # The transport is simulated: keep this request-format test independent
        # of the host's actual time without changing the production window gate.
        with patch.object(live.session, "get", return_value=resp) as mock_get, patch(
            "rss_pipeline.feed.time.sleep"
        ), patch("rss_pipeline.feed.datetime", wraps=datetime) as clock:
            clock.now.return_value = datetime(2026, 12, 30, 17, 5, tzinfo=ICT)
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

    def test_closed_window_pauses_before_any_http_request(self):
        live = Live()
        with patch("rss_pipeline.feed.datetime", wraps=datetime) as clock, patch.object(
            live.session, "get", side_effect=AssertionError("HTTP must not run in closed window")
        ):
            clock.now.return_value = datetime(2026, 12, 30, 9, 0, tzinfo=ICT)
            with self.assertRaises(Pause) as caught:
                live.feed({"day": "2026-12-29", "dept_id": "0304", "type": "15"})
            self.assertEqual(str(caught.exception), "window")
            self.assertEqual(caught.exception.delay, 28861.0)
            self.assertEqual(live.next_rss, 0.0)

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
