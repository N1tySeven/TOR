"""Checkpointed Artifact v2 publication with a single durable receipt writer."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
from pathlib import Path
import tempfile

from artifact_publisher_v2 import publish_record
from artifact_v2 import record_key


class BatchPublishError(RuntimeError):
    def __init__(self, message, receipt, diagnostics=None):
        super().__init__(message)
        self.receipt = receipt
        self.diagnostics = diagnostics or {}


def _atomic_json(path: Path, value: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    finally:
        if os.path.exists(temp_name):
            os.unlink(temp_name)


def _error_summary(exc: Exception) -> dict:
    result = {"type": type(exc).__name__}
    for field in ("status_code", "errno"):
        value = getattr(exc, field, None)
        if isinstance(value, int) and not isinstance(value, bool):
            result[field] = value
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code.isascii() and code.replace("_", "").isalnum() and len(code) <= 64:
        result["code"] = code
    return result


def publish_batch_resumable(client, bucket: str, records, receipt_path,
                            *, target_id: str, input_fingerprint: str,
                            max_workers: int = 4, reuse_receipt_proofs: bool = False) -> dict:
    """Verify/publish records in parallel and persist per-record verified receipts.

    By default recheck completed records on resume. Opt-in receipt reuse skips
    those reads and requires a separate full remote verification before marker.
    Only this coordinator writes the receipt after each worker succeeds.
    """
    if not isinstance(target_id, str) or not target_id or "@" in target_id:
        raise ValueError("target_id must be a non-secret storage identity")
    if not isinstance(input_fingerprint, str) or not input_fingerprint:
        raise ValueError("input_fingerprint is required")
    if not isinstance(max_workers, int) or isinstance(max_workers, bool) or not 1 <= max_workers <= 32:
        raise ValueError("max_workers must be an integer from 1 through 32")

    records = list(records)
    keys = [record_key(m.source, m.partition, m.record_id, m.version) for m, _ in records]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate manifest identity in batch")
    manifest_hashes = {
        record_key(m.source, m.partition, m.record_id, m.version): hashlib.sha256(
            (json.dumps(m.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        ).hexdigest()
        for m, _ in records
    }
    path = Path(receipt_path)
    identity = {"schema_version": "artifact-v2-batch-receipt-1", "target_id": target_id,
                "bucket": bucket, "input_fingerprint": input_fingerprint,
                "expected_manifest_keys": sorted(keys)}
    if path.exists():
        prior = json.loads(path.read_text(encoding="utf-8"))
        for field, expected in identity.items():
            if prior.get(field) != expected:
                raise ValueError(f"Existing batch receipt identity mismatch: {field}")
        completed = dict(prior.get("verified_records", {}))
        if not set(completed).issubset(keys):
            raise ValueError("Existing receipt contains a record outside this batch")
        for key, item in completed.items():
            if item.get("manifest_sha256") != manifest_hashes[key] or item.get("verified") is not True:
                raise ValueError("Existing receipt record proof does not match input")
    else:
        completed = {}

    receipt = {**identity, "status": "partial", "verified_records": completed,
               "failures": {}, "max_workers": max_workers}
    _atomic_json(path, receipt)
    failures = {}
    diagnostics = {}
    result_by_key = {}
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="artifact-batch-v2") as pool:
        futures = {}
        for (manifest, content), key in zip(records, keys):
            if reuse_receipt_proofs and key in completed:
                continue
            futures[pool.submit(publish_record, client, bucket, manifest, content)] = key
        for future in as_completed(futures):
            key = futures[future]
            try:
                result = future.result()
            except Exception as exc:
                failures[key] = _error_summary(exc)
                diagnostics[key] = f"{type(exc).__name__}: {exc}"
                receipt["failures"] = dict(sorted(failures.items()))
                _atomic_json(path, receipt)
                continue
            result_by_key[key] = result
            completed[key] = {"manifest_sha256": manifest_hashes[key], "verified": True,
                              "blobs_uploaded": result["blobs_uploaded"],
                              "blobs_reused": result["blobs_reused"]}
            receipt["verified_records"] = dict(sorted(completed.items()))
            receipt["failures"] = dict(sorted(failures.items()))
            _atomic_json(path, receipt)

    if failures:
        raise BatchPublishError(f"Artifact v2 batch partially published: {len(failures)} record(s) failed",
                                receipt, diagnostics)
    receipt["status"] = "complete"
    receipt["failures"] = {}
    receipt["record_count"] = len(keys)
    _atomic_json(path, receipt)
    return {"status": "complete", "record_count": len(keys),
            "blobs_uploaded": sum(r["blobs_uploaded"] for r in result_by_key.values()),
            "blobs_reused": sum(r["blobs_reused"] for r in result_by_key.values()),
            "receipt_path": str(path)}
