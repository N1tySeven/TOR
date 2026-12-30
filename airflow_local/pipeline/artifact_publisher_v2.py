"""Idempotent, read-back-verified publisher for the Artifact v2 manifest contract."""

import hashlib
import io
import json
import time
import threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

from artifact_v2 import record_key


_blob_locks_guard = threading.Lock()
_blob_locks = {}


def _key_lock(bucket: str, key: str):
    identity = (bucket, key)
    with _blob_locks_guard:
        return _blob_locks.setdefault(identity, threading.Lock())


def _read_object(client, bucket: str, key: str) -> bytes:
    response = client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        release = getattr(response, "release_conn", None)
        if release is not None:
            release()


def _open_source(source):
    return source.open("rb") if isinstance(source, Path) else io.BytesIO(source)


def _source_info(source):
    digest = hashlib.sha256()
    size = 0
    with _open_source(source) as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def _remote_matches_source(client, bucket, key, source, expected_size, expected_sha):
    response = client.get_object(bucket, key)
    try:
        digest = hashlib.sha256()
        size = 0
        with _open_source(source) as local:
            while True:
                remote = response.read(1024 * 1024)
                current = local.read(1024 * 1024)
                if remote != current:
                    return False
                if not remote:
                    break
                digest.update(remote)
                size += len(remote)
        return size == expected_size and digest.hexdigest() == expected_sha
    finally:
        response.close()
        release = getattr(response, "release_conn", None)
        if release is not None:
            release()


def _put_manifest_if_absent(client, bucket, key, source, expected_size, expected_sha) -> bool:
    """Conditionally create an immutable manifest and reconcile ambiguous PUT outcomes.

    MinIO/SILO's S3 API supports If-None-Match on a single PUT. Manifests are
    serialized in-memory JSON, so this path is deliberately used only for the
    small manifest object; large source blobs keep their streaming upload path.
    """
    put = getattr(client, "_put_object", None)
    if not callable(put):
        raise TypeError("S3 client does not support conditional manifest creation")
    with _open_source(source) as stream:
        body = stream.read()
    if len(body) != expected_size or hashlib.sha256(body).hexdigest() != expected_sha:
        raise ValueError(f"Manifest source changed before upload: {key}")
    content_type = "application/json"
    try:
        put(bucket, key, body, headers={"Content-Type": content_type, "If-None-Match": "*"})
    except Exception as put_error:
        # A 412/conditional race or a timeout after the server committed is
        # resolved by checking the object. Never overwrite a conflicting value.
        try:
            stat = client.stat_object(bucket, key)
        except Exception as stat_error:
            missing = (getattr(stat_error, "status_code", None) == 404
                       or str(getattr(stat_error, "code", "")) in {"NoSuchKey", "NotFound"}
                       or isinstance(stat_error, FileNotFoundError))
            if missing:
                raise put_error
            raise
        if stat.size == expected_size and _remote_matches_source(
                client, bucket, key, source, expected_size, expected_sha):
            return False
        raise ValueError(f"Immutable manifest conflict: {key}") from put_error

    if not _remote_matches_source(client, bucket, key, source, expected_size, expected_sha):
        raise ValueError(f"Manifest read-back verification failed: {key}")
    return True


def _put_verified_once(client, bucket: str, key: str, source, expected_size: int, expected_sha: str) -> bool:
    """Return True when uploaded, False when an identical object already existed."""
    with _key_lock(bucket, key):
        try:
            stat = client.stat_object(bucket, key)
        except Exception as exc:
            missing = (getattr(exc, "status_code", None) == 404
                       or str(getattr(exc, "code", "")) in {"NoSuchKey", "NotFound"}
                       or isinstance(exc, FileNotFoundError))
            if not missing:
                raise
        else:
            if stat.size != expected_size:
                raise ValueError(f"Existing object size mismatch: {key}")
            if not _remote_matches_source(client, bucket, key, source, expected_size, expected_sha):
                raise ValueError(f"SHA-256 collision/content mismatch: {key}")
            return False

        if key.endswith("/manifest.json"):
            return _put_manifest_if_absent(client, bucket, key, source, expected_size, expected_sha)
        with _open_source(source) as stream:
            client.put_object(bucket, key, stream, expected_size,
                              content_type="application/octet-stream")
        if not _remote_matches_source(client, bucket, key, source, expected_size, expected_sha):
            raise ValueError(f"Read-back verification failed: {key}")
        return True


def retry_storage_call(call):
    from urllib3.exceptions import TimeoutError as UrllibTimeout
    from requests.exceptions import Timeout as RequestsTimeout
    waits = (5, 15, 30)
    for attempt in range(4):
        try:
            return call()
        except Exception as exc:
            pending, seen, timed_out = [exc], set(), False
            while pending:
                item = pending.pop()
                if id(item) in seen:
                    continue
                seen.add(id(item))
                if isinstance(item, (TimeoutError, UrllibTimeout, RequestsTimeout)):
                    timed_out = True
                pending.extend(x for x in (item.__cause__, None if item.__suppress_context__ else item.__context__,
                                            getattr(item, 'reason', None), *item.args)
                               if isinstance(x, BaseException))
            if not timed_out or attempt == 3:
                raise
            print(json.dumps({'event':'artifact_v2_timeout_retry','retry':attempt+1,
                              'wait_seconds':waits[attempt]}),flush=True)
            time.sleep(waits[attempt])


def _put_verified(client, bucket: str, key: str, source, expected_size: int, expected_sha: str) -> bool:
    return retry_storage_call(lambda: _put_verified_once(client, bucket, key, source, expected_size, expected_sha))


def publish_record(client, bucket: str, manifest, contents_by_occurrence: dict[str, bytes]) -> dict:
    """Upload and verify content blobs before an immutable record manifest."""
    if not bucket or "/" in bucket:
        raise ValueError("Invalid bucket")
    entries = manifest.artifacts
    expected_ids = {entry.occurrence_id for entry in entries}
    if set(contents_by_occurrence) != expected_ids:
        raise ValueError("Artifact content set does not match manifest occurrences")
    uploaded_blobs = reused_blobs = 0
    for entry in entries:
        source = contents_by_occurrence[entry.occurrence_id]
        if not isinstance(source, (bytes, Path)):
            raise ValueError(f"Artifact source must be bytes or pathlib.Path: {entry.occurrence_id}")
        size, digest = _source_info(source)
        if size != entry.size_bytes:
            raise ValueError(f"Artifact size mismatch: {entry.occurrence_id}")
        if digest != entry.sha256:
            raise ValueError(f"Artifact SHA-256 mismatch: {entry.occurrence_id}")
        uploaded = _put_verified(client, bucket, entry.blob_key, source, size, digest)
        uploaded_blobs += int(uploaded)
        reused_blobs += int(not uploaded)

    manifest_body = (json.dumps(manifest.to_dict(), ensure_ascii=False, sort_keys=True,
                                separators=(",", ":")) + "\n").encode("utf-8")
    manifest_sha = hashlib.sha256(manifest_body).hexdigest()
    key = record_key(manifest.source, manifest.partition, manifest.record_id, manifest.version)
    published = _put_verified(client, bucket, key, manifest_body, len(manifest_body), manifest_sha)
    return {"manifest_key": key, "manifest_sha256": manifest_sha,
            "manifest_created": published, "blobs_uploaded": uploaded_blobs,
            "blobs_reused": reused_blobs, "verified": True}


def publish_records_parallel(client, bucket: str, records, *, max_workers: int = 4) -> list[dict]:
    """Publish independent records with a strict concurrency cap and stable result order.

    Each record is a (RecordManifest, {occurrence_id: bytes or Path}) pair. Duplicate
    manifest identities are rejected before any write to avoid concurrent replace.
    """
    if not isinstance(max_workers, int) or isinstance(max_workers, bool) or not 1 <= max_workers <= 32:
        raise ValueError("max_workers must be an integer from 1 through 32")
    records = list(records)
    keys = [record_key(m.source, m.partition, m.record_id, m.version) for m, _ in records]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate manifest identity in parallel batch")
    results = [None] * len(records)
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="artifact-publish") as pool:
        futures = {pool.submit(publish_record, client, bucket, manifest, content): i
                   for i, (manifest, content) in enumerate(records)}
        for future in as_completed(futures):
            results[futures[future]] = future.result()
    return results
