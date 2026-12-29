"""Immutable cross-DAG publication and verified consumer handoff in MinIO."""
from __future__ import annotations
import csv
import hashlib
import base64
import time
from http.client import IncompleteRead
from io import BytesIO
import json
from pathlib import Path
import re

from EGP.batch_file_pipeline.cleaner import batch_month, digest
from EGP.batch_file_pipeline.publish_minio import TABLE_FILES, publication

FILES = TABLE_FILES + ("jp_no.csv", "dept_code.csv")
PREFIX = "cleaned/egp-batch/"
SCHEMA = "egp-batch-handoff-v1"


def payload(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


class HandoffStore:
    def __init__(self, client, bucket):
        self.client, self.bucket = client, bucket

    def ensure(self):
        from minio.error import S3Error
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)
        try:
            self.client.get_bucket_policy(self.bucket)
        except S3Error as exc:
            if exc.code != "NoSuchBucketPolicy":
                raise
        else:
            raise ValueError("Refusing handoff bucket with configured policy")
        n = self.client.get_bucket_notification(self.bucket)
        if any((n.cloud_func_config_list, n.queue_config_list, n.topic_config_list)):
            raise ValueError("Refusing handoff bucket with configured notifications")

    def keys(self):
        if not self.client.bucket_exists(self.bucket):
            return []
        return [o.object_name for o in self.client.list_objects(self.bucket, prefix=PREFIX, recursive=True)]

    def sha256(self, key):
        from minio.error import S3Error
        from urllib3.exceptions import ProtocolError, ReadTimeoutError
        try:
            obj = self.client.stat_object(self.bucket, key, extra_headers={"x-amz-checksum-mode": "ENABLED"})
        except S3Error as exc:
            if exc.code == "NoSuchKey":
                return None
            raise
        # Only a native S3 full-object checksum qualifies, never user metadata
        # or a multipart/composite ETag. Older uploads need a byte-for-byte read.
        headers = {k.lower(): v for k, v in obj.metadata.items()}
        checksum = headers.get("x-amz-checksum-sha256")
        if checksum and headers.get("x-amz-checksum-type") == "FULL_OBJECT":
            raw = base64.b64decode(checksum, validate=True)
            if len(raw) != 32:
                raise ValueError("Invalid S3 SHA-256 length")
            return raw.hex()
        if not obj.etag or obj.size < 0:
            raise ValueError("Missing immutable S3 identity or size")
        etag = '"' + obj.etag.strip('"') + '"'
        value = hashlib.sha256()
        pos = 0
        while pos < obj.size:
            end = min(pos + 4 * 1024 * 1024, obj.size)
            for attempt in range(5):
                try:
                    r = self.client.get_object(self.bucket, key, offset=pos, length=end-pos,
                                               request_headers={"If-Match": etag})
                    try:
                        if (r.status != 206 or r.headers.get("ETag") != etag
                                or r.headers.get("Content-Range") != f"bytes {pos}-{end-1}/{obj.size}"):
                            raise ValueError("S3 range or object changed during SHA verification")
                        for block in r.stream(256 * 1024):
                            if pos + len(block) > end:
                                raise ValueError("S3 returned excess bytes")
                            value.update(block)
                            pos += len(block)
                        if pos != end:
                            raise IncompleteRead(b"", end-pos)
                    finally:
                        r.close()
                        r.release_conn()
                except (ProtocolError, IncompleteRead, ReadTimeoutError, ConnectionError) as exc:
                    if pos == end:
                        break
                    if attempt == 4:
                        raise IOError(f"S3 SHA verification interrupted: {key} at {pos}/{obj.size}") from exc
                    print(f"S3_SHA_RESUME {key} offset={pos} retry={attempt+1}", flush=True)
                    time.sleep(2 ** attempt)
                else:
                    break
            if pos == obj.size or pos % (32 * 1024 * 1024) == 0:
                print(f"S3_SHA_READ {key} bytes={pos}/{obj.size}", flush=True)
        return value.hexdigest()

    def read(self, key):
        r = self.client.get_object(self.bucket, key)
        try:
            return r.read()
        finally:
            r.close()
            r.release_conn()

    def put(self, key, source, content_type):
        file = isinstance(source, Path)
        size = source.stat().st_size if file else len(source)
        options = {"content_type": content_type}
        # A single slow PUT can outlive S3's signature time window even if the
        # client clock is correct. Bound each signed request to 16 MiB. Only
        # single-part uploads can advertise a full-object native checksum;
        # multipart objects are verified by ranged readback after completion.
        part_size = 16 * 1024 * 1024
        options["part_size"] = part_size
        if size <= part_size:
            expected = digest(source) if file else sha(source)
            options["metadata"] = {"x-amz-checksum-sha256": base64.b64encode(bytes.fromhex(expected)).decode("ascii")}
        if file:
            self.client.fput_object(self.bucket, key, str(source), **options)
        else:
            self.client.put_object(self.bucket, key, BytesIO(source), size, **options)

    def download(self, key, path):
        self.client.fget_object(self.bucket, key, str(path))


def publish(clean: Path, store):
    prefix, objects, base = publication(clean)
    original = (clean / "manifest.json").read_bytes()
    manifest = json.loads(base)
    if not manifest.get("catalog_revision"):
        raise ValueError("Split publication requires a verified catalog revision")
    local = json.loads(original)
    for name in ("jp_no.csv", "dept_code.csv"):
        path = clean / name
        d = local["output_files"][name]
        if digest(path) != d["sha256"]:
            raise ValueError(f"Handoff SHA mismatch: {name}")
        objects[name] = {"key": prefix + name, "sha256": d["sha256"], "size_bytes": path.stat().st_size,
                         "rows": d["rows"]}
    manifest.update({"schema": SCHEMA, "bucket": store.bucket, "objects": objects,
                     "cleaner_manifest": {"key": prefix + "cleaner-manifest.json",
                                          "sha256": sha(original), "size_bytes": len(original)}})
    body = payload(manifest)
    marker = payload({"schema": SCHEMA, "manifest_sha256": sha(body), "revision": manifest["catalog_revision"]})
    descriptors = [(d["key"], clean / name, d["sha256"], "text/csv") for name, d in objects.items()]
    descriptors += [(prefix + "cleaner-manifest.json", original, sha(original), "application/json"),
                    (prefix + "manifest.json", body, sha(body), "application/json"),
                    (prefix + "_READY", marker, sha(marker), "application/json")]
    ready = store.sha256(prefix + "_READY")
    missing = []
    for key, data, expected, mime in descriptors:
        actual = store.sha256(key)
        if actual is None:
            missing.append((key, data, expected, mime))
        elif actual != expected:
            raise ValueError(f"Remote immutable handoff SHA conflict: {key}")
    if ready and missing:
        raise ValueError("Committed handoff has missing objects")
    for key, data, expected, mime in missing:
        store.put(key, data, mime)
        if store.sha256(key) != expected:
            raise ValueError(f"Upload SHA mismatch: {key}")
    return {"bucket": store.bucket, "prefix": prefix, "status": "published" if missing else "already_complete",
            "uploaded": len(missing), "reused": len(descriptors) - len(missing)}


def _check_descriptor(d, key):
    if (d.get("key") != key or not re.fullmatch(r"[a-f0-9]{64}", d.get("sha256", ""))
            or not isinstance(d.get("size_bytes"), int) or d["size_bytes"] <= 0):
        raise ValueError(f"Invalid handoff descriptor: {key}")


def read_snapshot(store, prefix):
    raw = store.read(prefix + "manifest.json")
    ready = json.loads(store.read(prefix + "_READY"))
    manifest = json.loads(raw)
    revision = manifest.get("catalog_revision", "")
    month = batch_month(manifest["source_batch"])
    if (manifest.get("schema") != SCHEMA or manifest.get("bucket") != store.bucket
            or not re.fullmatch(r"[a-f0-9]{64}", revision)
            or prefix != f"{PREFIX}{month}/revisions/{revision}/"
            or ready != {"schema": SCHEMA, "manifest_sha256": sha(raw), "revision": revision}
            or set(manifest["objects"]) != set(FILES)):
        raise ValueError("Handoff commit/manifest mismatch")
    for name, d in manifest["objects"].items():
        _check_descriptor(d, prefix + name)
    _check_descriptor(manifest["cleaner_manifest"], prefix + "cleaner-manifest.json")
    return {"prefix": prefix, "manifest_sha256": sha(raw), "manifest": manifest}


def discover(store):
    snapshots = [read_snapshot(store, key.removesuffix("_READY")) for key in store.keys()
                 if re.fullmatch(r"cleaned/egp-batch/[0-9]{4}-[0-9]{2}/revisions/[a-f0-9]{64}/_READY", key)]
    return sorted(snapshots, key=lambda x: (x["manifest"]["batch_month"],
                                           max(x["manifest"]["catalog_dates"].values()), x["prefix"]))


def materialize(store, selected, target: Path, names):
    current = read_snapshot(store, selected["prefix"])
    if current != selected:
        raise ValueError("Pinned handoff manifest changed")
    manifest = current["manifest"]
    target.mkdir(parents=True, exist_ok=True)
    files = {name: manifest["objects"][name] for name in names}
    files["manifest.json"] = manifest["cleaner_manifest"]
    for name, d in files.items():
        path = target / name
        if not path.is_file() or path.stat().st_size != d["size_bytes"] or digest(path) != d["sha256"]:
            part = path.with_suffix(path.suffix + ".part")
            store.download(d["key"], part)
            if part.stat().st_size != d["size_bytes"] or digest(part) != d["sha256"]:
                raise ValueError(f"Handoff SHA/size mismatch: {name}")
            part.replace(path)
    cleaner = json.loads((target / "manifest.json").read_bytes())
    if (cleaner.get("catalog_revision") != manifest["catalog_revision"]
            or cleaner.get("source_batch") != manifest["source_batch"]
            or any(cleaner["output_files"][name]["sha256"] != manifest["objects"][name]["sha256"]
                   for name in names)):
        raise ValueError("Handoff Cleaner manifest does not match")
    return target


def union_departments(store, snapshots):
    codes = set()
    for snapshot in snapshots:
        manifest = snapshot["manifest"]
        if read_snapshot(store, snapshot["prefix"]) != snapshot:
            raise ValueError("Pinned handoff changed")
        d = manifest["objects"]["dept_code.csv"]
        data = store.read(d["key"])
        if len(data) != d["size_bytes"] or sha(data) != d["sha256"]:
            raise ValueError("Department handoff SHA/size mismatch")
        rows = csv.DictReader(data.decode("utf-8-sig").splitlines())
        for row in rows:
            if re.fullmatch(r"[0-9]{4,5}", row["dept_code"]):
                codes.add(row["dept_code"])
    return sorted(codes)
