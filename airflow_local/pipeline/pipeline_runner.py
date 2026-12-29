"""Worker entry point for the manual e-GP and DBD integration lab."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime
import json
import os
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo


EGP_BUCKET = "egp-batch-test"
DBD_BUCKET = "dbd-egp-batch-airflow-test"


@dataclass(frozen=True)
class Batch:
    runtime: Path
    code: str
    date: str
    limit: int
    revision: str | None = None

    def __post_init__(self):
        if not re.fullmatch(r"(?:25|26)[0-9]{2}(?:0[1-9]|1[0-2])", self.code):
            raise ValueError("Use a valid Buddhist-era YYYYMM for batch")
        if date.fromisoformat(self.date).isoformat() != self.date or not 1 <= self.limit <= 100:
            raise ValueError("Invalid DBD date or limit (1–100)")
        if self.revision is not None and not re.fullmatch(r"[a-f0-9]{64}", self.revision):
            raise ValueError("Invalid catalog revision")

    @property
    def month(self):
        return f"{int(self.code[:4]) - 543:04d}-{self.code[4:]}"

    @property
    def raw_root(self):
        return self.runtime / "egp-raw"

    @property
    def raw(self):
        root = self.raw_root
        return root / "revisions" / self.revision / self.month if self.revision else root / self.month

    @property
    def clean(self):
        root = self.runtime / "egp-clean"
        return root / "revisions" / self.revision / self.month if self.revision else root / self.month

    @property
    def dbd(self):
        root = self.runtime / "dbd" / self.code
        if self.revision:
            root = root / "revisions" / self.revision
        return root / f"{self.date}-limit{self.limit}"

    @property
    def observations(self):
        return self.dbd / "observations"

    @property
    def summary(self):
        return self.observations / "fetch-summary.json"

    @property
    def registry(self):
        return self.runtime / "dbd" / "registry.sqlite3"

    @property
    def ready(self):
        return self.dbd / "fetch-ready.json"


def fetch_action(batch: Batch):
    if not batch.dbd.exists():
        return "start"
    if batch.ready.is_file() and batch.summary.is_file():
        summary = json.loads(batch.summary.read_text(encoding="utf-8"))
        if summary.get("completed") and summary.get("failed") == 0 and not summary.get("stopped_reason"):
            return "reuse"
    raise ValueError(f"Previous DBD attempt is incomplete; inspect {batch.dbd} before retrying")


def successful_bundles(batch: Batch):
    summary = json.loads(batch.summary.read_text(encoding="utf-8"))
    if (not summary.get("completed") or summary["failed"] or summary["stopped_reason"]
            or summary["total"] != summary["processed"]):
        raise ValueError("DBD fetch incomplete or failed; publish was not started")
    manifests = sorted((batch.observations / batch.date).glob("*/*/manifest.json"))
    expected = (summary["processed"] - summary.get("skipped_no_exact_match", 0)
                - summary.get("profile_not_found", 0))
    if len(manifests) != expected:
        raise ValueError("DBD success count does not match complete observation bundles")
    return manifests


def source_for(batch: Batch, use_local: bool):
    return (Path(os.environ["PIPELINE_EXISTING_CSV_DIR"]) if use_local
            else batch.raw)


def catalog_mode():
    return (os.environ.get("PIPELINE_CATALOG_UPDATE_CHECK") == "true"
            and os.environ.get("PIPELINE_USE_LOCAL_CSV") != "true")


def collect_catalog(batch: Batch, run_id: str, catalog=None):
    from EGP.batch_file_pipeline.catalog_update import CatalogPage, collect_revision, read_selection
    from EGP.batch_file_pipeline.monthly import official_page
    if catalog is not None:
        return collect_revision(batch.runtime, run_id, catalog)
    try:
        read_selection(batch.runtime, run_id)
    except FileNotFoundError:
        pass
    else:
        return collect_revision(batch.runtime, run_id, None)
    with official_page(headed=False, timeout_ms=600000) as (page, check_access):
        return collect_revision(batch.runtime, run_id, CatalogPage(page, 600000, check_access))


def resolve_catalog_batch(batch: Batch, run_id: str):
    from EGP.batch_file_pipeline.catalog_update import read_selection
    selected = read_selection(batch.runtime, run_id)
    return Batch(batch.runtime, selected["source_batch"], batch.date, batch.limit,
                 selected["revision"])


def verify_clean_revision(batch):
    if batch.revision:
        manifest = json.loads((batch.clean / "manifest.json").read_text(encoding="utf-8"))
        if manifest.get("schema") == "common-identifier-selection-v1":
            from dbd_pipeline.registry_input import verify_registry_input
            if manifest.get("selection_id") != batch.revision:
                raise ValueError("DBD Registry manifest does not match pinned selection")
            verify_registry_input(batch.clean / "manifest.json")
            return
        if manifest.get("catalog_revision") != batch.revision or manifest.get("source_batch") != batch.code:
            raise ValueError("Cleaner manifest does not match selected catalog revision")


def catalog_dbd_history(batch):
    """Do not strand previous deliveries or repeat definitive misses within a revision."""
    if not batch.revision:
        return set()
    excluded = set()
    for path in (batch.runtime / "dbd").glob("*/revisions/*/*-limit*"):
        if path == batch.dbd or not path.is_dir():
            continue
        marker = path / "ingestion-complete.json"
        if not marker.is_file():
            raise ValueError(f"Previous catalog-aware DBD attempt is unpublished: {path}; resolve it first")
        delivery = json.loads(marker.read_text(encoding="utf-8"))
        misses = delivery.get("no_match_tax_ids", [])
        if (delivery.get("catalog_revision") != path.parent.name
                or delivery.get("date") != path.name.split("-limit")[0]
                or delivery.get("status") != "published" or not isinstance(misses, list)
                or not all(isinstance(tax, str) and re.fullmatch(r"[0-9]{13}", tax) for tax in misses)):
            raise ValueError(f"Invalid DBD delivery receipt: {marker}")
        if path.parent.name == batch.revision:
            excluded.update(misses)
    print(f"DBD_CATALOG_PREVIOUS_NO_MATCH_SKIPPED {len(excluded)}", flush=True)
    return excluded


def record_dbd_delivery(batch):
    if not batch.revision:
        return
    checkpoint = batch.dbd / "checkpoint.json"
    misses = (json.loads(checkpoint.read_text(encoding="utf-8")).get("no_match_tax_ids", [])
              if checkpoint.is_file() else [])
    summary = json.loads(batch.summary.read_text(encoding="utf-8"))
    if len(set(misses)) != summary.get("skipped_no_exact_match", 0):
        raise ValueError("DBD no-match receipt and summary differ")
    marker = batch.dbd / "ingestion-complete.json"
    pending = marker.with_suffix(".json.tmp")
    pending.write_text(json.dumps({"status": "published", "catalog_revision": batch.revision,
                                    "date": batch.date, "no_match_tax_ids": sorted(set(misses))}),
                       encoding="utf-8")
    pending.replace(marker)


def collect_csv(batch: Batch, use_local: bool):
    from EGP.batch_file_pipeline.cleaner import source_metadata
    from EGP.batch_file_pipeline.monthly import (RECEIPT, URL, cache_raw, collect_official,
                                                 raw_files)

    if batch.clean.is_dir():
        print(f"Reusing existing Cleaner output: {batch.clean}")
        return
    source = source_for(batch, use_local)
    if use_local:
        raw_files(source, batch.code)
        print(f"Using 4 existing CSV files: {source}")
        return
    if source.exists():
        expected = json.loads((source / RECEIPT).read_text(encoding="utf-8"))
        actual = source_metadata(raw_files(source, batch.code))
        if expected != {"source_batch": batch.code, "catalog": URL, "inputs": actual}:
            raise ValueError("Cached downloads do not match their receipt")
        print(f"Reusing verified e-GP downloads: {source}")
    else:
        cache_raw(source, batch.raw_root, batch.code,
                  lambda stage, code: collect_official(stage, code, headed=False, timeout_ms=600000))


def clean_csv(batch: Batch, use_local: bool):
    from EGP.batch_file_pipeline.cleaner import prepare_batch
    from EGP.batch_file_pipeline.publish_minio import publication

    if batch.clean.exists():
        verify_clean_revision(batch)
        prefix, _, _ = publication(batch.clean)
        expected = f"cleaned/egp-batch/{batch.month}/"
        if batch.revision:
            expected += f"revisions/{batch.revision}/"
        if prefix != expected:
            raise ValueError("Cleaner output is from a different month")
        print(f"Verified existing Cleaner output: {batch.clean}")
    else:
        if batch.revision:
            receipt = json.loads((batch.raw / "download-manifest.json").read_text(encoding="utf-8"))
            if receipt.get("revision") != batch.revision or receipt.get("source_batch") != batch.code:
                raise ValueError("Raw receipt does not match selected catalog revision")
        print(prepare_batch(source_for(batch, use_local), batch.clean.parent, batch.code))
        verify_clean_revision(batch)


def dbd_fetch(batch: Batch):
    from playwright.sync_api import sync_playwright
    from dbd_pipeline.collection import fetch
    from dbd_pipeline.state import State

    verify_clean_revision(batch)
    if fetch_action(batch) == "reuse":
        print(f"Reusing completed DBD attempt: {batch.dbd}")
        return
    excluded = catalog_dbd_history(batch)
    with sync_playwright() as p:
        executable = Path(p.chromium.executable_path)
        if not executable.is_file():
            raise ValueError("DBD Chromium executable is missing")
    os.environ["DBD_PDF_BROWSER"] = str(executable)
    batch.dbd.mkdir(parents=True, exist_ok=False)
    state = State(batch.registry)
    cfg = {
        "database": batch.clean / "jp_no.csv", "output": batch.observations,
        "structured_output": batch.dbd / "structured", "state": state.path,
        "delay_seconds": 1.0,
        "skip_exact_miss_ids": excluded,
    }
    code = fetch(cfg, state, batch.date, mode="new", limit=batch.limit, batch_size=batch.limit,
                 checkpoint=batch.dbd / "checkpoint.json", max_retries=0,
                 input_manifest=batch.clean / "manifest.json")
    if code:
        raise RuntimeError(f"DBD returned {code}; review {batch.dbd} before any retry")
    if not batch.summary.exists():
        batch.summary.parent.mkdir(parents=True, exist_ok=True)
        batch.summary.write_text(json.dumps({
            "total": 0, "processed": 0, "failed": 0, "completed": True, "stopped_reason": None,
            "skipped_no_exact_match": 0,
        }), encoding="utf-8")
    manifests = successful_bundles(batch)
    batch.ready.write_text(json.dumps({"successful_bundles": len(manifests)}), encoding="utf-8")
    print(f"DBD completed with {len(manifests)} successful bundles")


def minio_config(batch: Batch, bucket=None, *, target=None):
    from dotenv import dotenv_values
    settings = target.credentials if target else dotenv_values(os.environ["PIPELINE_MINIO_ENV"], encoding="utf-8-sig")
    keys = {key: settings.get(key) for key in ("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY")}
    if not all(keys.values()):
        raise ValueError("Missing credentials in mounted MinIO settings")
    endpoint = target.endpoint if target else os.environ["PIPELINE_MINIO_ENDPOINT"]
    return {
        "output": batch.observations, "structured_output": batch.dbd / "structured",
        "state": batch.dbd / "ingest-state.sqlite3", "credentials": keys,
        "storage": {"backend": "minio", "endpoint": endpoint, "secure": target.secure if target else False,
                    "bucket": bucket or DBD_BUCKET},
    }


def publish_minio(batch: Batch, *, include_egp=True, dbd_bucket=None, target=None):
    from EGP.batch_file_pipeline.publish_minio import BUCKET, MinioStore, publish_batch
    from dbd_pipeline.storage import ingest, sink_for
    verify_clean_revision(batch)
    if not batch.ready.is_file():
        raise ValueError("DBD fetch did not write a success receipt")
    manifests = successful_bundles(batch)
    bucket = dbd_bucket or DBD_BUCKET
    if target is not None:
        if include_egp or bucket != target.dbd or not (bucket == "dbd-raw" or bucket.startswith("dbd-split-test-fixture-")):
            raise ValueError("Invalid split DBD destination")
    elif bucket != DBD_BUCKET and not bucket.startswith("dbd-split-test-"):
        raise ValueError("Unexpected non-test DBD bucket configured")
    cfg = minio_config(batch, bucket, target=target)
    if cfg["storage"]["bucket"] != bucket:
        raise ValueError("DBD storage bucket mismatch")
    sink = sink_for(cfg)
    if manifests:
        check_dbd_bucket(sink, bucket)
    result = {"status": "published", "bucket": bucket, "records": len(manifests)}
    if include_egp:
        if BUCKET != EGP_BUCKET:
            raise ValueError("Unexpected non-test e-GP bucket configured")
        store = MinioStore(sink.client)
        result = publish_batch(batch.clean, store, prepare_store=store.ensure_private_bucket)
        print(result, flush=True)
    if not manifests:
        print("DBD MinIO skipped: no successful company observations")
        record_dbd_delivery(batch)
        return result
    if ingest(cfg, batch.date):
        raise RuntimeError("DBD ingestion failed; inspect MinIO test ingestion logs")
    record_dbd_delivery(batch)
    return result


def check_dbd_bucket(sink, bucket):
    from minio.error import S3Error
    if not bucket or sink.bucket != bucket:
        raise ValueError("DBD storage bucket mismatch")
    if not sink.client.bucket_exists(bucket):
        sink.client.make_bucket(bucket)
    try:
        sink.client.get_bucket_policy(bucket)
    except S3Error as exc:
        if exc.code != "NoSuchBucketPolicy":
            raise
    else:
        raise ValueError("DBD bucket has a configured policy")
    n = sink.client.get_bucket_notification(bucket)
    if any((n.cloud_func_config_list, n.queue_config_list, n.topic_config_list)):
        raise ValueError("DBD bucket has configured notifications")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("collect", "clean", "dbd", "minio"))
    args = parser.parse_args()
    repo = Path(__file__).absolute().parent.parent
    sys.path[:0] = [str(repo), str(repo / "DBD"), str(repo / "DBD" / "src")]
    run_date = datetime.fromisoformat(os.environ["PIPELINE_RUN_AT"]).astimezone(ZoneInfo("Asia/Bangkok"))
    batch = Batch(Path(os.environ["PIPELINE_RUNTIME"]), os.environ["PIPELINE_BATCH"],
                  run_date.date().isoformat(), int(os.environ["PIPELINE_DBD_LIMIT"]))
    use_local = os.environ["PIPELINE_USE_LOCAL_CSV"] == "true"
    run_id = os.environ.get("PIPELINE_RUN_ID", "")
    if catalog_mode():
        if args.step == "collect":
            collect_catalog(batch, run_id)
            return
        batch = resolve_catalog_batch(batch, run_id)
    print(f"{args.step}: e-GP month {batch.month}, DBD date {batch.date}, limit {batch.limit}", flush=True)
    if args.step in ("collect", "clean"):
        (collect_csv if args.step == "collect" else clean_csv)(batch, use_local)
    elif args.step == "dbd":
        dbd_fetch(batch)
    else:
        result = publish_minio(batch)
        if catalog_mode():
            from EGP.batch_file_pipeline.catalog_update import mark_published
            mark_published(batch.runtime, run_id, result)


if __name__ == "__main__":
    main()
