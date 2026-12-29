import contextlib
import io
import json
import unittest
from unittest.mock import Mock

import requests
import dbd_search


class RequestTimingTest(unittest.TestCase):
    def test_search_request_emits_safe_timing(self):
        response = Mock(status_code=200, headers={})
        response.json.return_value = {"contents": []}
        client = Mock()
        client.request.return_value = response
        log = io.StringIO()
        with contextlib.redirect_stderr(log):
            result = dbd_search._request_api_json(client, "secret-token", dbd_search.SEARCH_PATH,
                                                   method="POST", payload={"keyword": "1234567890123"},
                                                   timeout=30)
        self.assertEqual(result, {"contents": []})
        event = json.loads(log.getvalue())
        self.assertEqual((event["event"], event["operation"], event["status"]),
                         ("dbd_http_timing", "search", 200))
        self.assertGreaterEqual(event["elapsed_ms"], 0)
        self.assertNotIn("secret-token", log.getvalue())
        self.assertNotIn("1234567890123", log.getvalue())

    def test_timeout_is_logged_and_preserved(self):
        client = Mock()
        client.post.side_effect = requests.ReadTimeout("sensitive")
        log = io.StringIO()
        with contextlib.redirect_stderr(log):
            with self.assertRaises(requests.ReadTimeout):
                dbd_search._get_id_token(client, 30)
        event = json.loads(log.getvalue())
        self.assertEqual((event["operation"], event["error_type"]), ("refresh", "ReadTimeout"))
        self.assertNotIn("sensitive", log.getvalue())

    def test_only_profile_404_gets_specific_exception(self):
        client = Mock()
        response = requests.Response()
        response.status_code = 404
        response.url = "https://example.invalid"
        client.request.return_value = response
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(dbd_search.ProfileNotFoundError):
                dbd_search._request_api_json(client, "token", "/api/v1/company-profiles/info/3/0000000000002", timeout=30)
            with self.assertRaises(requests.HTTPError) as caught:
                dbd_search._request_api_json(client, "token", "/api/v1/company-profiles/committees/3/0000000000002", timeout=30)
        self.assertNotIsInstance(caught.exception, dbd_search.ProfileNotFoundError)
