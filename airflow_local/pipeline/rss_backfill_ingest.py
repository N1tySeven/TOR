"""Backfill ingest adapter: existing D:\\tor-data\\raw_egp v3 projects -> Artifact v2 in MinIO/SILO.

Strictly read-only against raw_egp and refuses to write into protected live flat buckets
(`egp-rss-raw`, `egp-batch-cleaned`, `identifier-registry`, `dbd-raw`).
Designed to run as a separate Airflow DAG (`rss_backfill_ingest_pipeline`) alongside the scheduled `rss_pipeline`.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from urllib.parse import urlsplit

PIPELINE_DIR = Path(__file__).resolve().parent
if str(PIPELINE_DIR) not in sys.path:
    sys.path.insert(0, str(PIPELINE_DIR))

from artifact_batch_v2 import _atomic_json, publish_batch_resumable
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key

DEFAULT_SOURCE = "egp-rss-backfill"
DEFAULT_BUCKET = "egp-rss-backfill-v2"
PROTECTED_BUCKETS = frozenset({
    "egp-rss-raw",
    "egp-batch-cleaned",
    "identifier-registry",
    "dbd-raw",
})
_FY_RE = re.compile(r"^\d{4}$")
_PROJECT_ID_RE = re.compile(r"^[0-9]{11}$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")
_ROLE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_RECEIPT_SCHEMA = "artifact-v2-batch-receipt-1"
_LOCAL_HOSTNAMES = frozenset({"minio", "silo", "localhost"})


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _canonical_bytes(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_bucket(bucket: str) -> str:
    if not isinstance(bucket, str) or not _BUCKET_RE.fullmatch(bucket):
        raise ValueError(f"Invalid target bucket name: {bucket!r}")
    if bucket in PROTECTED_BUCKETS:
        raise ValueError(f"Refusing to write Artifact v2 data into protected bucket: {bucket}")
    return bucket


def _is_loopback_or_local_host(hostname: str) -> bool:
    host = hostname.lower().rstrip(".")
    if host in _LOCAL_HOSTNAMES or host.endswith(".localhost"):
        return True
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback or ip.is_unspecified


def validate_storage_endpoint(
    endpoint: str,
    console: str = "",
    *,
    allow_loopback: bool = False,
) -> tuple[str, bool]:
    url = urlsplit(endpoint or "")
    if (
        url.scheme not in ("http", "https")
        or not url.hostname
        or url.username is not None
        or url.password is not None
        or url.path not in ("", "/")
        or url.query
        or url.fragment
        or url.netloc.endswith(":")
        or any(c.isspace() for c in url.netloc)
        or url.port == 0
    ):
        raise ValueError("MINIO_ENDPOINT must be a clean HTTP(S) S3 API URL without credentials or path")
    if not allow_loopback and _is_loopback_or_local_host(url.hostname):
        raise ValueError("Refusing loopback/local storage endpoint without RSS_BACKFILL_ALLOW_LOOPBACK=true")
    if console:
        con = urlsplit(console)
        if con.hostname and (con.hostname.lower().rstrip("."), con.port) == (url.hostname.lower().rstrip("."), url.port):
            raise ValueError("Storage API endpoint cannot use the console endpoint")
    return url.netloc, url.scheme == "https"


def connect_state(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(str(db_path))
    db.row_factory = sqlite3.Row
    db.execute(
        """CREATE TABLE IF NOT EXISTS ingested_projects (
            bucket TEXT NOT NULL,
            target_id TEXT NOT NULL,
            fiscal_year TEXT NOT NULL,
            project_id TEXT NOT NULL,
            version TEXT NOT NULL,
            manifest_key TEXT NOT NULL,
            manifest_sha256 TEXT NOT NULL,
            blobs_uploaded INTEGER NOT NULL DEFAULT 0,
            blobs_reused INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (bucket, target_id, fiscal_year, project_id, version)
        )"""
    )
    db.commit()
    return db


def _safe_project_file(project_dir: Path, rel_path: str) -> Path:
    if not isinstance(rel_path, str) or not rel_path or rel_path.startswith(("/", "\\")) or "\x00" in rel_path:
        raise ValueError(f"Invalid manifest file path: {rel_path!r}")
    rel = Path(rel_path)
    if rel.is_absolute() or rel.drive or ".." in rel.parts:
        raise ValueError(f"Path traversal rejected: {rel_path!r}")
    root = project_dir.resolve()
    raw_target = root / rel
    if raw_target.is_symlink():
        raise ValueError(f"Symlink artifact rejected: {rel_path!r}")
    target = raw_target.resolve()
    try:
        target.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"File escapes project directory: {rel_path!r}") from exc
    if not target.is_file():
        raise FileNotFoundError(f"Missing manifest artifact: {target}")
    return target


def _normalize_role(value) -> str:
    role = str(value or "source_artifact").strip()
    return role if _ROLE_RE.fullmatch(role) else "source_artifact"


def build_record_from_project_dir(
    project_dir: Path,
    fiscal_year: str,
    *,
    source: str = DEFAULT_SOURCE,
) -> tuple[RecordManifest, dict[str, Path]]:
    """Convert one completed v3 raw_egp project directory into (RecordManifest, paths_by_occurrence)."""
    if not _FY_RE.fullmatch(fiscal_year):
        raise ValueError(f"Invalid fiscal_year: {fiscal_year!r}")
    complete_marker = _safe_project_file(project_dir, ".download-complete")
    if not complete_marker.is_file():
        raise ValueError(f"Project missing .download-complete: {project_dir}")
    manifest_path = _safe_project_file(project_dir, "download-manifest.json")

    raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(raw_manifest, dict):
        raise ValueError(f"download-manifest.json must be a JSON object: {project_dir}")
    if raw_manifest.get("version") != 3:
        raise ValueError(f"Unsupported download-manifest version: {raw_manifest.get('version')!r}")
    project_id = str(raw_manifest.get("project_id") or "").strip()
    if not _PROJECT_ID_RE.fullmatch(project_id) or project_id != project_dir.name:
        raise ValueError(f"Manifest project_id mismatch: {project_id!r} vs {project_dir.name!r}")
    files = raw_manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError(f"Project manifest has no files: {project_dir}")

    project_info = {}
    project_info_sha = ""
    raw_info_path = project_dir / "project_info.json"
    if raw_info_path.exists() or raw_info_path.is_symlink():
        info_path = _safe_project_file(project_dir, "project_info.json")
        project_info_sha = _sha256_file(info_path)
        try:
            loaded = json.loads(info_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                project_info = loaded
        except (OSError, ValueError):
            project_info = {}

    entity_refs = {"project_id": project_id, "fiscal_year": fiscal_year}
    dept_code = str(project_info.get("dept_id") or "").strip()
    if dept_code:
        entity_refs["dept_code"] = dept_code
    announce_type = str(project_info.get("anounce_type") or "").strip()
    if announce_type:
        entity_refs["announce_type"] = announce_type

    validated_items: list[tuple[str, dict, str]] = []
    seen_paths: set[str] = set()
    for item in files:
        if not isinstance(item, dict):
            raise ValueError(f"Manifest file entry must be an object: {project_dir}")
        rel_name = item.get("path")
        if not isinstance(rel_name, str) or not rel_name:
            raise ValueError(f"Manifest file entry missing valid string path: {project_dir}")
        if rel_name in seen_paths:
            raise ValueError(f"Duplicate manifest file path: {rel_name!r}")
        seen_paths.add(rel_name)
        validated_items.append((rel_name, item, _normalize_role(item.get("artifact_role"))))

    validated_items.sort(key=lambda t: t[0])
    version_basis = {
        "files": [
            {
                "path": rel_name,
                "bytes": item.get("bytes"),
                "sha256": str(item.get("sha256") or "").lower(),
                "role": role,
            }
            for rel_name, item, role in validated_items
        ],
        "project_info_sha256": project_info_sha,
    }
    version = "v-" + hashlib.sha256(_canonical_bytes(version_basis)).hexdigest()[:16]

    entries: list[ArtifactEntry] = []
    paths_by_occurrence: dict[str, Path] = {}
    for idx, (rel_name, item, role) in enumerate(validated_items, start=1):
        file_path = _safe_project_file(project_dir, rel_name)
        sha = str(item.get("sha256") or "").lower()
        if not _SHA256_RE.fullmatch(sha):
            raise ValueError(f"Invalid sha256 in {project_dir.name}/{rel_name}: {sha!r}")
        size_bytes = item.get("bytes")
        if not isinstance(size_bytes, int) or isinstance(size_bytes, bool) or size_bytes < 0:
            raise ValueError(f"Invalid byte size in {project_dir.name}/{rel_name}: {size_bytes!r}")
        occurrence_id = f"f{idx:02d}-{sha[:12]}"
        locator = str(item.get("source_file_id") or f"raw_egp/{fiscal_year}/{project_id}/{rel_name}")
        entries.append(
            ArtifactEntry(
                occurrence_id=occurrence_id,
                role=role,
                original_name=file_path.name,
                source_locator=locator,
                size_bytes=size_bytes,
                sha256=sha,
                blob_key=blob_key(sha),
                entity_refs=dict(entity_refs),
            )
        )
        paths_by_occurrence[occurrence_id] = file_path

    rss_item = project_info.get("rss_item") if isinstance(project_info.get("rss_item"), dict) else {}
    metadata = {
        "manifest_source_version": raw_manifest.get("version"),
        "completed_at": raw_manifest.get("completed_at"),
        "dept_code": entity_refs.get("dept_code", ""),
        "announce_type": entity_refs.get("announce_type", ""),
        "announce_date_query": project_info.get("announce_date_query"),
        "pub_date": rss_item.get("pub_date", ""),
        "title": rss_item.get("title", ""),
        "scraped_at": project_info.get("scraped_at", ""),
        "raw_origin": f"raw_egp/{fiscal_year}/{project_id}",
    }
    manifest = RecordManifest(
        source=source,
        partition=fiscal_year,
        record_id=project_id,
        version=version,
        artifacts=tuple(entries),
        metadata=metadata,
    )
    return manifest, paths_by_occurrence


def _load_verified_keys(db: sqlite3.Connection, bucket: str, target_id: str | None = None) -> set[tuple[str, str]]:
    if target_id:
        rows = db.execute(
            "SELECT fiscal_year, project_id FROM ingested_projects WHERE status = 'verified' AND bucket = ? AND target_id = ?",
            (bucket, target_id),
        )
    else:
        rows = db.execute(
            "SELECT fiscal_year, project_id FROM ingested_projects WHERE status = 'verified' AND bucket = ?",
            (bucket,),
        )
    return {(row["fiscal_year"], row["project_id"]) for row in rows}


def discover_pending_projects(
    raw_root: Path,
    state_db: Path,
    *,
    bucket: str = DEFAULT_BUCKET,
    target_id: str | None = None,
    fiscal_year: str = "",
    limit: int = 500,
) -> tuple[dict, list[dict]]:
    """Scan raw_egp fiscal-year dirs newest-first and return (summary_counts, pending_items)."""
    bucket = validate_bucket(bucket)
    if fiscal_year and not _FY_RE.fullmatch(fiscal_year):
        raise ValueError(f"Invalid fiscal_year filter: {fiscal_year!r}")
    if limit < 0:
        raise ValueError("limit must be >= 0 (0 = unlimited)")
    if not raw_root.is_dir():
        raise ValueError(f"raw_root does not exist: {raw_root}")

    if fiscal_year:
        candidate = raw_root / fiscal_year
        fy_dirs = [candidate] if candidate.is_dir() and not candidate.is_symlink() else []
    else:
        fy_dirs = sorted(
            (p for p in raw_root.iterdir() if p.is_dir() and not p.is_symlink() and _FY_RE.fullmatch(p.name)),
            key=lambda p: p.name,
            reverse=True,
        )

    with closing(connect_state(state_db)) as db:
        verified = _load_verified_keys(db, bucket, target_id=target_id)

    pending: list[dict] = []
    skipped_incomplete = 0
    already_verified = 0
    total_complete = 0
    by_year: dict[str, dict[str, int]] = {}

    for fy_dir in fy_dirs:
        fy = fy_dir.name
        yr = {"complete": 0, "verified": 0, "queued": 0, "incomplete": 0}
        with os.scandir(fy_dir) as it:
            entries = sorted(
                (e for e in it if e.is_dir(follow_symlinks=False) and not e.name.startswith(".")),
                key=lambda e: e.name,
            )
        for entry in entries:
            proj_dir = Path(entry.path)
            if not _PROJECT_ID_RE.fullmatch(entry.name):
                continue
            marker = proj_dir / ".download-complete"
            manifest = proj_dir / "download-manifest.json"
            if (
                marker.is_symlink()
                or manifest.is_symlink()
                or not marker.is_file()
                or not manifest.is_file()
            ):
                skipped_incomplete += 1
                yr["incomplete"] += 1
                continue
            total_complete += 1
            yr["complete"] += 1
            if (fy, entry.name) in verified:
                already_verified += 1
                yr["verified"] += 1
                continue
            if limit == 0 or len(pending) < limit:
                pending.append({"fiscal_year": fy, "project_id": entry.name, "path": str(proj_dir)})
                yr["queued"] += 1
        by_year[fy] = yr

    summary = {
        "bucket": bucket,
        "target_id": target_id or "",
        "fiscal_year_filter": fiscal_year or "all",
        "total_complete": total_complete,
        "already_verified": already_verified,
        "queued": len(pending),
        "skipped_incomplete": skipped_incomplete,
        "limit": limit,
        "by_year": by_year,
    }
    return summary, pending


def _persist_verified_from_receipt(
    state_db: Path,
    bucket: str,
    target_id: str,
    receipt: dict,
    meta_by_key: dict[str, tuple[str, str, str]],
    *,
    expected_fingerprint: str,
) -> None:
    if (
        receipt.get("schema_version") != _RECEIPT_SCHEMA
        or receipt.get("bucket") != bucket
        or receipt.get("target_id") != target_id
        or receipt.get("input_fingerprint") != expected_fingerprint
        or receipt.get("expected_manifest_keys") != sorted(meta_by_key)
    ):
        return
    verified_records = receipt.get("verified_records")
    if not isinstance(verified_records, dict) or not verified_records:
        return
    now = _utc_now()
    with closing(connect_state(state_db)) as db:
        with db:
            for mkey, proof in verified_records.items():
                if not isinstance(proof, dict) or proof.get("verified") is not True or mkey not in meta_by_key:
                    continue
                fy, project_id, version = meta_by_key[mkey]
                db.execute(
                    """INSERT OR REPLACE INTO ingested_projects(
                        bucket, target_id, fiscal_year, project_id, version,
                        manifest_key, manifest_sha256, blobs_uploaded, blobs_reused, status, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'verified', ?)""",
                    (
                        bucket,
                        target_id,
                        fy,
                        project_id,
                        version,
                        mkey,
                        proof["manifest_sha256"],
                        int(proof.get("blobs_uploaded", 0)),
                        int(proof.get("blobs_reused", 0)),
                        now,
                    ),
                )


def ingest_batch(
    client,
    bucket: str,
    pending_items: list[dict],
    state_db: Path,
    receipt_path: Path,
    *,
    target_id: str,
    source: str = DEFAULT_SOURCE,
    max_workers: int = 4,
    ensure_bucket: bool = True,
) -> dict:
    """Build Artifact v2 records for pending_items, publish via publish_batch_resumable, and record state."""
    bucket = validate_bucket(bucket)
    if ensure_bucket and not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    records: list[tuple[RecordManifest, dict[str, Path]]] = []
    meta_by_key: dict[str, tuple[str, str, str]] = {}
    skipped_invalid: list[dict] = []
    for item in pending_items:
        fy = item["fiscal_year"]
        proj_dir = Path(item["path"])
        try:
            manifest, content = build_record_from_project_dir(proj_dir, fy, source=source)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            skipped_invalid.append({"fiscal_year": fy, "project_id": item["project_id"], "error": type(exc).__name__})
            continue
        mkey = record_key(manifest.source, manifest.partition, manifest.record_id, manifest.version)
        if mkey in meta_by_key:
            skipped_invalid.append({"fiscal_year": fy, "project_id": item["project_id"], "error": "duplicate_manifest_key"})
            continue
        records.append((manifest, content))
        meta_by_key[mkey] = (fy, manifest.record_id, manifest.version)

    if not records:
        return {
            "status": "noop",
            "record_count": 0,
            "blobs_uploaded": 0,
            "blobs_reused": 0,
            "skipped_invalid": skipped_invalid,
            "bucket": bucket,
        }

    fingerprint = hashlib.sha256(_canonical_bytes(sorted(meta_by_key))).hexdigest()
    result = None
    try:
        result = publish_batch_resumable(
            client,
            bucket,
            records,
            receipt_path,
            target_id=target_id,
            input_fingerprint=fingerprint,
            max_workers=max_workers,
        )
    finally:
        if Path(receipt_path).is_file():
            try:
                receipt = json.loads(Path(receipt_path).read_text(encoding="utf-8"))
                if isinstance(receipt, dict):
                    _persist_verified_from_receipt(
                        state_db,
                        bucket,
                        target_id,
                        receipt,
                        meta_by_key,
                        expected_fingerprint=fingerprint,
                    )
            except (OSError, ValueError):
                pass
    return {**result, "bucket": bucket, "skipped_invalid": skipped_invalid}


def verify_receipt(
    client,
    bucket: str,
    receipt_path: Path,
    *,
    target_id: str | None = None,
    sample: int = 50,
) -> dict:
    """Validate receipt completeness and confirm manifests/blobs exist in bucket with expected hashes/sizes."""
    bucket = validate_bucket(bucket)
    if sample < 0:
        raise ValueError("sample must be >= 0 (0 = verify all)")
    receipt = json.loads(Path(receipt_path).read_text(encoding="utf-8"))
    if not isinstance(receipt, dict):
        raise ValueError("Receipt must be a JSON object")
    if receipt.get("schema_version") != _RECEIPT_SCHEMA:
        raise ValueError(f"Unexpected receipt schema_version: {receipt.get('schema_version')!r}")
    if receipt.get("bucket") != bucket:
        raise ValueError(f"Receipt bucket mismatch: {receipt.get('bucket')!r} != {bucket!r}")
    if target_id is not None and receipt.get("target_id") != target_id:
        raise ValueError(f"Receipt target_id mismatch: {receipt.get('target_id')!r} != {target_id!r}")
    if receipt.get("status") != "complete" or receipt.get("failures"):
        raise ValueError(f"Receipt is not complete: status={receipt.get('status')!r}")
    expected_keys = receipt.get("expected_manifest_keys")
    verified = receipt.get("verified_records")
    if not isinstance(expected_keys, list) or not isinstance(verified, dict):
        raise ValueError("Receipt missing expected_manifest_keys or verified_records")
    if not expected_keys or len(expected_keys) != len(set(expected_keys)) or set(verified) != set(expected_keys):
        raise ValueError("Receipt verified_records do not match expected_manifest_keys")
    if receipt.get("record_count") != len(expected_keys):
        raise ValueError("Receipt record_count mismatch")
    for mkey, proof in verified.items():
        if not isinstance(proof, dict) or proof.get("verified") is not True:
            raise ValueError(f"Receipt entry not marked verified: {mkey}")

    keys = sorted(verified)
    if sample > 0:
        keys = keys[:sample]
    checked_manifests = 0
    checked_blobs = 0
    for mkey in keys:
        resp = client.get_object(bucket, mkey)
        try:
            body = resp.read()
        finally:
            resp.close()
            release = getattr(resp, "release_conn", None)
            if release is not None:
                release()
        sha = hashlib.sha256(body).hexdigest()
        if sha != verified[mkey]["manifest_sha256"]:
            raise ValueError(f"Manifest SHA mismatch during verify: {mkey}")
        manifest = json.loads(body.decode("utf-8"))
        for art in manifest["artifacts"]:
            stat = client.stat_object(bucket, art["blob_key"])
            if stat.size != art["size_bytes"]:
                raise ValueError(f"Blob size mismatch during verify: {art['blob_key']}")
            checked_blobs += 1
        checked_manifests += 1
    return {
        "status": "verified",
        "bucket": bucket,
        "checked_manifests": checked_manifests,
        "checked_blobs": checked_blobs,
    }


def _client_from_env():
    from dotenv import dotenv_values
    from minio import Minio

    raw_env_path = os.getenv("PIPELINE_SILO_ENV")
    if not raw_env_path:
        raise ValueError("Missing PIPELINE_SILO_ENV pointing to storage credentials env file")
    env_path = Path(raw_env_path)
    if not env_path.is_file():
        raise ValueError(f"Storage env file not found: {env_path}")
    settings = dotenv_values(env_path, encoding="utf-8-sig", interpolate=False)
    endpoint = settings.get("MINIO_ENDPOINT") or ""
    console = settings.get("MINIO_CONSOLE") or ""
    access = settings.get("MINIO_ACCESS_KEY") or ""
    secret = settings.get("MINIO_SECRET_KEY") or ""
    if not access or not secret:
        raise ValueError("PIPELINE_SILO_ENV must define MINIO_ACCESS_KEY and MINIO_SECRET_KEY")
    allow_loopback = os.getenv("RSS_BACKFILL_ALLOW_LOOPBACK") == "true"
    netloc, secure = validate_storage_endpoint(endpoint, console, allow_loopback=allow_loopback)
    client = Minio(netloc, access_key=access, secret_key=secret, secure=secure)
    return client, netloc


def _resolve_target_id_hint() -> str | None:
    raw_env_path = os.getenv("PIPELINE_SILO_ENV")
    if not raw_env_path or not Path(raw_env_path).is_file():
        return None
    from dotenv import dotenv_values

    settings = dotenv_values(Path(raw_env_path), encoding="utf-8-sig", interpolate=False)
    endpoint = settings.get("MINIO_ENDPOINT") or ""
    console = settings.get("MINIO_CONSOLE") or ""
    if not endpoint:
        return None
    allow_loopback = os.getenv("RSS_BACKFILL_ALLOW_LOOPBACK") == "true"
    try:
        netloc, _ = validate_storage_endpoint(endpoint, console, allow_loopback=allow_loopback)
    except ValueError:
        return None
    return netloc


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("scan", "publish", "verify"))
    args = parser.parse_args(argv)

    raw_root = Path(os.environ.get("RSS_BACKFILL_RAW_ROOT", "/opt/raw-egp"))
    runtime = Path(os.environ.get("RSS_BACKFILL_RUNTIME", "/opt/pipeline-runtime/rss-backfill-ingest"))
    bucket = validate_bucket(os.environ.get("RSS_BACKFILL_BUCKET", DEFAULT_BUCKET))
    fiscal_year = os.environ.get("RSS_BACKFILL_FISCAL_YEAR", "").strip()
    batch_size = int(os.environ.get("RSS_BACKFILL_BATCH_SIZE", "500"))
    max_workers = int(os.environ.get("RSS_BACKFILL_MAX_WORKERS", "4"))
    verify_sample = int(os.environ.get("RSS_BACKFILL_VERIFY_SAMPLE", "50"))
    run_id = os.environ.get("RSS_BACKFILL_RUN_ID", "").strip()
    if not run_id:
        raise ValueError("RSS_BACKFILL_RUN_ID must be set to a unique run identifier")
    run_hash = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]

    state_db = runtime / "ingest_state.sqlite3"
    run_dir = runtime / "runs" / run_hash
    pending_file = run_dir / "pending.json"
    receipt_file = run_dir / "receipt.json"

    if args.stage == "scan":
        target_hint = _resolve_target_id_hint()
        summary, pending = discover_pending_projects(
            raw_root, state_db, bucket=bucket, target_id=target_hint, fiscal_year=fiscal_year, limit=batch_size
        )
        _atomic_json(pending_file, {"run_id": run_id, "bucket": bucket, "summary": summary, "pending": pending})
        print("RSS_BACKFILL_SCAN " + json.dumps(summary, ensure_ascii=False), flush=True)
        return 0

    client, target_id = _client_from_env()
    if args.stage == "publish":
        if not pending_file.is_file():
            raise ValueError(f"Missing scan snapshot: {pending_file}")
        snapshot = json.loads(pending_file.read_text(encoding="utf-8"))
        if not isinstance(snapshot, dict) or snapshot.get("run_id") != run_id:
            raise ValueError("Scan snapshot run_id mismatch")
        if snapshot.get("bucket") != bucket:
            raise ValueError("Scan snapshot bucket mismatch")
        resolved_root = raw_root.resolve()
        pending_items = snapshot.get("pending")
        if not isinstance(pending_items, list):
            raise ValueError("Scan snapshot pending list invalid")
        for item in pending_items:
            p = Path(item["path"]).resolve()
            try:
                p.relative_to(resolved_root)
            except ValueError as exc:
                raise ValueError(f"Pending path escapes raw_root: {p}") from exc
        result = ingest_batch(
            client,
            bucket,
            pending_items,
            state_db,
            receipt_file,
            target_id=target_id,
            max_workers=max_workers,
        )
        print("RSS_BACKFILL_PUBLISH " + json.dumps(result, ensure_ascii=False), flush=True)
        return 0

    if not receipt_file.is_file():
        if pending_file.is_file():
            snapshot = json.loads(pending_file.read_text(encoding="utf-8"))
            if isinstance(snapshot, dict) and snapshot.get("run_id") == run_id and snapshot.get("pending") == []:
                print("RSS_BACKFILL_VERIFY " + json.dumps({"status": "noop", "reason": "empty_batch"}), flush=True)
                return 0
        raise ValueError(f"Missing receipt file for verify: {receipt_file}")
    result = verify_receipt(client, bucket, receipt_file, target_id=target_id, sample=verify_sample)
    print("RSS_BACKFILL_VERIFY " + json.dumps(result, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
