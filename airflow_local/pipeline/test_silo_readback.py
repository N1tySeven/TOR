"""Regression checks for split handoff and Registry verification."""
import hashlib
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from urllib3.exceptions import ProtocolError, IncompleteRead

from split_handoff import HandoffStore
from identifier_registry import RegistryStore


class Response:
    def __init__(self, data, start, total, fail=False):
        self.data, self.fail = data, fail
        self.closed = self.released = False
        self.status = 206
        self.headers = {"Content-Range": f"bytes {start}-{start+len(data)-1}/{total}", "ETag": '"example"'}

    def stream(self, amt):
        if self.fail:
            yield self.data[:2]
            raise ProtocolError("Connection broken", IncompleteRead(2, len(self.data)-2))
        yield self.data

    def close(self):
        self.closed = True

    def release_conn(self):
        self.released = True


class ReadbackTest(unittest.TestCase):
    def setUp(self):
        self.data = b'abcdef'
        self.requests = []
        self.responses = []
        self.info = SimpleNamespace(size=6, etag="example", metadata={})

    def stat_object(self, bucket, key, **kw):
        return self.info

    def get_object(self, bucket, key, offset=0, length=0, request_headers=None):
        self.requests.append((offset, length, request_headers))
        r = Response(self.data[offset:offset+length or None], offset, len(self.data),
                     fail=len(self.requests)==1)
        self.responses.append(r)
        return r

    @patch("time.sleep", return_value=None)
    def test_incomplete_read_resumes_without_hashing_twice(self, _):
        actual = RegistryStore(self, "bucket").sha256("sample.csv")
        self.assertEqual(actual, hashlib.sha256(b'abcdef').hexdigest())
        self.assertEqual([(o, n) for o,n,_ in self.requests], [(0, 6), (2, 4)])
        self.assertTrue(all(h["If-Match"] == '"example"' for _,_,h in self.requests))
        self.assertTrue(all(r.closed and r.released for r in self.responses))

    def test_changed_range_rejected(self):
        def wrong(*args, **kwargs):
            return Response(self.data, 1, 7)
        self.get_object = wrong
        with self.assertRaises(ValueError):
            HandoffStore(self, "bucket").sha256("sample.csv")

    @patch("time.sleep", return_value=None)
    def test_short_eof_cannot_commit_partial_hash(self, _):
        def short(*args, **kwargs):
            self.requests.append(True)
            r = Response(self.data, 0, 6)
            r.data = b""
            return r
        self.get_object = short
        with self.assertRaises(IOError):
            HandoffStore(self, "bucket").sha256("sample.csv")
        self.assertLessEqual(len(self.requests), 6)

    def test_s3_full_checksum_only(self):
        self.info.metadata = {"X-Amz-Checksum-Type":"FULL_OBJECT",
                              "X-Amz-Checksum-Sha256":"vvV+x/U6bUC+tkCngKY5yDvCmsipgW8fxsXG3Nk8RyE="}
        self.assertEqual(HandoffStore(self, "bucket").sha256("sample.csv"),
                         hashlib.sha256(b'abcdef').hexdigest())
        self.assertFalse(self.requests)

    @patch("time.sleep", return_value=None)
    def test_user_metadata_and_multipart_cannot_replace_real_digest(self, _):
        self.info.metadata = {"X-Amz-Meta-Sha256": "not-a-proof",
                              "X-Amz-Checksum-Type": "COMPOSITE",
                              "X-Amz-Checksum-Sha256": "not-a-full-checksum-2"}
        self.assertEqual(HandoffStore(self, "bucket").sha256("file"),
                         hashlib.sha256(self.data).hexdigest())
        self.assertTrue(self.requests)

    def test_reject_mixed_versions(self):
        def changed(*args, **kwargs):
            r = Response(self.data, 0, 6)
            r.headers["ETag"] = '"other"'
            return r
        self.get_object = changed
        with self.assertRaises(ValueError):
            HandoffStore(self, "bucket").sha256("file")

    def test_missing_is_not_access_denied(self):
        from minio.error import S3Error
        for code in ("NoSuchKey", "AccessDenied"):
            with patch.object(self, "stat_object", side_effect=S3Error(
                    None, code, "error", "file", "id", "host")):
                if code == "NoSuchKey":
                    self.assertIsNone(HandoffStore(self, "bucket").sha256("file"))
                else:
                    with self.assertRaises(S3Error):
                        HandoffStore(self, "bucket").sha256("file")

    def test_upload_sends_native_checksum(self):
        def put(bucket, key, data, size, **kwargs):
            self.assertEqual(data.read(), b"abcdef")
            self.assertEqual(kwargs["metadata"]["x-amz-checksum-sha256"],
                             "vvV+x/U6bUC+tkCngKY5yDvCmsipgW8fxsXG3Nk8RyE=")
        self.put_object = put
        HandoffStore(self, "bucket").put("sample.csv", b"abcdef", "text/csv")

    def test_large_upload_is_multipart_with_bounded_part_size(self):
        def fput(bucket, key, filename, **kwargs):
            self.assertEqual(kwargs["part_size"], 16 * 1024 * 1024)
            self.assertNotIn("metadata", kwargs)
        self.fput_object = fput
        with patch.object(Path, "stat", return_value=SimpleNamespace(st_size=100 * 1024 * 1024)):
            HandoffStore(self, "bucket").put("large.csv", Path("large.csv"), "text/csv")
