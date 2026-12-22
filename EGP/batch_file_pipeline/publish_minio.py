"""Publish the five e-GP clean tables to the dedicated private MinIO test bucket."""
from __future__ import annotations

import argparse
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import re
import sys

from .cleaner import SCHEMA, batch_month, digest


BUCKET = "egp-batch-test"
TABLE_FILES = (
    "projects.csv", "contracts.csv", "bidders.csv",
    "coordinates.csv", "completed_contracts.csv",
)


class MinioStore:
    def __init__(self, client):
        self.client = client

    def ensure_private_bucket(self):
        from minio.error import S3Error

        if not self.client.bucket_exists(BUCKET):
            self.client.make_bucket(BUCKET)
        try:
            self.client.get_bucket_policy(BUCKET)
        except S3Error as exc:
            if exc.code != "NoSuchBucketPolicy":
                raise
        else:
            raise ValueError(f"Refusing to use {BUCKET}: bucket policy is not empty")
        notifications = self.client.get_bucket_notification(BUCKET)
        if (notifications.cloud_func_config_list or notifications.queue_config_list
                or notifications.topic_config_list):
            raise ValueError(f"Refusing to use {BUCKET}: bucket notifications are configured")

    def sha256(self, key):
        from minio.error import S3Error

        try:
            response = self.client.get_object(BUCKET, key)
        except S3Error as exc:
            if exc.code == "NoSuchKey":
                return None
            raise
        try:
            value = hashlib.sha256()
            for chunk in response.stream(1024 * 1024):
                value.update(chunk)
            return value.hexdigest()
        finally:
            response.close()
            response.release_conn()

    def put(self, key, source, content_type):
        if isinstance(source, Path):
            self.client.fput_object(BUCKET, key, str(source), content_type=content_type)
        else:
            self.client.put_object(BUCKET, key, BytesIO(source), len(source),
                                   content_type=content_type)


def _encode_manifest(manifest: dict) -> bytes:
    return (json.dumps(manifest, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def publication(batch_dir: Path):
    raw_manifest = (batch_dir / "manifest.json").read_bytes()
    local = json.loads(raw_manifest)
    month = batch_month(local["source_batch"])
    if local.get("schema") != SCHEMA or local.get("batch_month") != month:
        raise ValueError("Invalid Cleaner manifest schema or batch month")
    prefix = f"cleaned/egp-batch/{month}/"
    provenance = {}
    if "catalog_revision" in local:
        revision = local["catalog_revision"]
        dates = local["catalog_dates"]
        identity = {"source_batch": local["source_batch"], "catalog_dates": dates, "inputs": local["inputs"]}
        expected = hashlib.sha256(json.dumps(identity, sort_keys=True, ensure_ascii=False,
                                             separators=(",", ":")).encode()).hexdigest()
        if not isinstance(revision, str) or not re.fullmatch(r"[a-f0-9]{64}", revision) or revision != expected:
            raise ValueError("Invalid catalog revision in Cleaner manifest")
        prefix += f"revisions/{revision}/"
        provenance = {"catalog_revision": revision, "catalog_dates": dates}
    objects = {}
    for filename in TABLE_FILES:
        path = batch_dir / filename
        descriptor = local["output_files"][filename]
        sha = digest(path)
        if sha != descriptor["sha256"]:
            raise ValueError(f"Local SHA-256 mismatch: {filename}")
        objects[filename] = {"key": prefix + filename, "sha256": sha,
                             "size_bytes": path.stat().st_size, "rows": descriptor["rows"]}
    manifest = {
        "schema": "egp-batch-minio-test-v1",
        **provenance,
        "bucket": BUCKET, "batch_month": month, "source_batch": local["source_batch"],
        "cleaner_schema": SCHEMA, "cleaner_manifest_sha256": hashlib.sha256(raw_manifest).hexdigest(),
        "source_files": local["inputs"], "input_rows": local["input_rows"],
        "quality_issues": local.get("quality_issues", {}),
        "objects": objects,
    }
    return prefix, objects, _encode_manifest(manifest)


def _newline_variant_checksums(batch_dir: Path, payload: bytes) -> set[str]:
    """Allow only LF/CRLF differences in the upstream Cleaner manifest."""
    cleaner_bytes = (batch_dir / "manifest.json").read_bytes()
    body = json.loads(payload)
    if hashlib.sha256(cleaner_bytes).hexdigest() != body["cleaner_manifest_sha256"]:
        raise ValueError("Cleaner manifest changed while preparing publication")
    normalized = cleaner_bytes.replace(b"\r\n", b"\n")
    checksums = set()
    for candidate in (normalized, normalized.replace(b"\n", b"\r\n")):
        body["cleaner_manifest_sha256"] = hashlib.sha256(candidate).hexdigest()
        checksums.add(hashlib.sha256(_encode_manifest(body)).hexdigest())
    return checksums


def publish_batch(batch_dir: Path, store, *, prepare_store=None) -> dict:
    """Publish in order. A completed batch is read-only; a partial one can resume."""
    prefix, objects, manifest = publication(batch_dir)
    if prepare_store is not None:
        prepare_store()
    manifest_key = prefix + "manifest.json"
    manifest_sha = hashlib.sha256(manifest).hexdigest()
    existing_manifest = store.sha256(manifest_key)
    if (existing_manifest is not None and existing_manifest != manifest_sha
            and existing_manifest not in _newline_variant_checksums(batch_dir, manifest)):
        raise ValueError(f"Remote manifest conflict: {manifest_key}")

    missing = []
    for filename, descriptor in objects.items():
        key = descriptor["key"]
        existing = store.sha256(key)
        if existing is None:
            missing.append(filename)
        elif existing != descriptor["sha256"]:
            raise ValueError(f"Remote object conflict: {key}")
    if existing_manifest and missing:
        raise ValueError(f"Complete batch has missing objects: {', '.join(missing)}")

    result = {"bucket": BUCKET, "prefix": prefix, "uploaded": 0, "reused": len(objects) - len(missing)}
    if existing_manifest:
        return {**result, "status": "already_complete", "reused": result["reused"] + 1}
    for filename in missing:
        descriptor = objects[filename]
        key = descriptor["key"]
        store.put(key, batch_dir / filename, "text/csv; charset=utf-8")
        if store.sha256(key) != descriptor["sha256"]:
            raise ValueError(f"Uploaded SHA-256 mismatch: {key}")
        result["uploaded"] += 1

    store.put(manifest_key, manifest, "application/json")
    if store.sha256(manifest_key) != manifest_sha:
        raise ValueError(f"Uploaded SHA-256 mismatch: {manifest_key}")
    return {**result, "status": "published", "uploaded": result["uploaded"] + 1}


def publish_to_test_minio(batch_dir: Path, env_file: Path | None = None):
    from minio import Minio

    config = {}
    if env_file:
        from dotenv import dotenv_values

        if not env_file.is_file():
            raise ValueError("Specified --env-file does not exist")
        config = dotenv_values(env_file, encoding="utf-8-sig")
    settings = {**config, **os.environ}
    access = settings.get("MINIO_ACCESS_KEY")
    secret = settings.get("MINIO_SECRET_KEY")
    if not access or not secret:
        raise ValueError("MINIO_ACCESS_KEY and MINIO_SECRET_KEY are required")
    endpoint = settings.get("MINIO_ENDPOINT", "127.0.0.1:9000")
    secure = str(settings.get("MINIO_SECURE", "false")).lower() in {"true", "1", "yes"}
    store = MinioStore(Minio(endpoint, access_key=access, secret_key=secret, secure=secure))
    return publish_batch(batch_dir, store, prepare_store=store.ensure_private_bucket)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-dir", required=True, type=Path)
    parser.add_argument("--env-file", type=Path, help="Optional existing MinIO credentials file")
    args = parser.parse_args(argv)
    try:
        result = publish_to_test_minio(args.batch_dir, args.env_file)
    except Exception as exc:
        print(f"e-GP MinIO test publish: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
