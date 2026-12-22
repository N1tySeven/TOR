"""Download an e-GP Data Gateway month, clean it, and publish to test MinIO."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import sys
from time import monotonic
from urllib.parse import urlsplit

from .cleaner import SCHEMA, SOURCES, batch_month, prepare_batch, source_metadata, source_rows
from .publish_minio import publish_to_test_minio


URL = "https://process5.gprocurement.go.th/egp-ogpc01-web/service-catalog/batch-file-list"
HOST = urlsplit(URL).hostname
DOWNLOAD_ORDER = ("completed_contracts", "coordinates", "bidders", "contracts")
STOP_CODES = {401, 403, 429}
RECEIPT = "download-manifest.json"
CHECKPOINT = "download-checkpoint.json"


def verify_download_name(actual: str, expected_title: str, batch: str):
    expected = f"{expected_title}_{batch}.csv"
    if re.sub(r"\s+", "", actual) != re.sub(r"\s+", "", expected):
        raise ValueError(f"Unexpected download filename {actual!r}; expected {expected!r}")


def validate_csv(path: Path, name: str):
    if not path.is_file() or not path.stat().st_size:
        raise ValueError(f"Missing or empty e-GP batch file ({name}): {path.name}")
    rows = source_rows(path, name)
    try:
        first = next(rows, None)
        if first is not None and first[1] is None:
            raise ValueError(f"First data row does not match CSV schema: {name}")
    finally:
        rows.close()


def download_checkpointed(stage: Path, batch: str, name: str, fetch):
    """Only a validated, hashed file is reusable; interrupted .part files never are."""
    checkpoint = stage / CHECKPOINT
    state = {"source_batch": batch, "catalog": URL, "inputs": {}}
    if checkpoint.exists():
        state = json.loads(checkpoint.read_text(encoding="utf-8"))
        if (state.get("source_batch") != batch or state.get("catalog") != URL
                or not isinstance(state.get("inputs"), dict)):
            raise ValueError("Download checkpoint does not match batch/catalog")
    path = stage / f"{SOURCES[name][0]}_{batch}.csv"
    previous = state["inputs"].get(name)
    if previous is not None and path.is_file() and path.stat().st_size:
        actual = source_metadata({name: path})[name]
        if actual == previous:
            print(f"e-GP checkpoint reuse: {name} bytes={actual['size_bytes']} sha256={actual['sha256']}",
                  file=sys.stderr, flush=True)
            return
    if previous is not None or path.exists():
        print(f"e-GP checkpoint invalid/unverified: {name}; downloading again",
              file=sys.stderr, flush=True)
    part = path.with_suffix(".csv.part")
    start = monotonic()
    print(f"e-GP download: {name} status=started", file=sys.stderr, flush=True)
    try:
        fetch(part)
        validate_csv(part, name)
        part.replace(path)
        actual = source_metadata({name: path})[name]
        state["inputs"][name] = actual
        pending = checkpoint.with_suffix(".json.tmp")
        pending.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        pending.replace(checkpoint)
    except Exception as exc:
        print(f"e-GP download: {name} status=failed elapsed_seconds={monotonic()-start:.2f}"
              f" error_type={type(exc).__name__}", file=sys.stderr, flush=True)
        raise
    print(f"e-GP download: {name} status=verified bytes={actual['size_bytes']}"
          f" sha256={actual['sha256']} elapsed_seconds={monotonic()-start:.2f}",
          file=sys.stderr, flush=True)


def download_from_page(page, stage: Path, batch: str, timeout_ms: int, check_access):
    """Drive only the visible CSV controls, serially, starting with a small file."""
    table = page.get_by_role("table").filter(has=page.get_by_role(
        "columnheader", name="รายการข้อมูล", exact=True))
    # Some releases render header cells using td rather than th.
    if not table.count():
        table = page.get_by_role("table").filter(
            has=page.get_by_text("รายการข้อมูล", exact=True))
    table.wait_for(timeout=timeout_ms)
    for name in DOWNLOAD_ORDER:
        check_access()
        def fetch(part):
            title = SOURCES[name][0]
            label = title if name != "coordinates" else (
                r"ข้อมูลละติจูด\s*ลองติจูด\s*โครงการก่อสร้าง")
            dataset = page.get_by_role("cell", name=re.compile(f"^{label}$"))
            row = table.get_by_role("row").filter(has=dataset)
            icon = row.get_by_role("img", name="CSV File", exact=True)
            icon.first.wait_for(timeout=timeout_ms)
            if icon.count() != 1:
                raise ValueError(f"Expected one official CSV control for {name}")
            try:
                print(f"e-GP waiting for download: {name} timeout_ms={timeout_ms}",
                      file=sys.stderr, flush=True)
                with page.expect_download(timeout=timeout_ms) as download_event:
                    icon.click(timeout=timeout_ms)
                download = download_event.value
                verify_download_name(download.suggested_filename, title, batch)
                print(f"e-GP download event received: {name}", file=sys.stderr, flush=True)
                download.save_as(part)
            except Exception:
                check_access()
                raise
            check_access()
        download_checkpointed(stage, batch, name, fetch)
        check_access()


@contextmanager
def official_page(*, headed: bool, timeout_ms: int):
    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=not headed)
        try:
            context = browser.new_context(accept_downloads=True)
            page = context.new_page()
            denied = []

            def on_response(response):
                if urlsplit(response.url).hostname == HOST and response.status in STOP_CODES:
                    denied.append(response.status)

            def check_access():
                if denied:
                    raise ValueError(f"e-GP denied or throttled the request (HTTP {denied[0]}); stopping")
                if urlsplit(page.url).hostname != HOST:
                    raise ValueError("e-GP left the official catalog; stopping without sign-in")
                challenge = page.get_by_text(re.compile(
                    r"verify you are human|checking your browser|ยืนยันว่าคุณไม่ใช่โรบอต", re.I))
                if challenge.first.is_visible():
                    raise ValueError("e-GP requested a browser verification; stopping")

            context.on("response", on_response)
            result = page.goto(URL, wait_until="domcontentloaded", timeout=timeout_ms)
            check_access()
            if result is None or not result.ok:
                raise ValueError("e-GP catalog did not load successfully")
            try:
                yield page, check_access
            except Exception:
                check_access()
                raise
        finally:
            browser.close()


def collect_official(stage: Path, batch: str, *, headed: bool, timeout_ms: int):
    with official_page(headed=headed, timeout_ms=timeout_ms) as (page, check_access):
        download_from_page(page, stage, batch, timeout_ms, check_access)


def raw_files(root: Path, batch: str):
    files = {k: root / f"{v[0]}_{batch}.csv" for k, v in SOURCES.items()}
    for name, path in files.items():
        if not path.is_file() or not path.stat().st_size:
            raise ValueError(f"Missing or empty e-GP batch file ({name}): {path.name}")
    return files


def cache_raw(cache: Path, raw_root: Path, batch: str, collect):
    raw_root.mkdir(parents=True, exist_ok=True)
    batch_month(batch)
    stage = raw_root / f".egp-download-{batch}"
    stage.mkdir(exist_ok=True)
    collect(stage, batch)
    paths = raw_files(stage, batch)
    for name, path in paths.items():
        validate_csv(path, name)
    receipt = {"source_batch": batch, "catalog": URL, "inputs": source_metadata(paths)}
    if (stage / CHECKPOINT).exists():
        saved = json.loads((stage / CHECKPOINT).read_text(encoding="utf-8"))
        if saved != receipt:
            raise ValueError("Completed files do not match per-file download checkpoint")
    (stage / RECEIPT).write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n",
                                 encoding="utf-8")
    if cache.exists():
        raise ValueError(f"Download cache already exists; refusing to overwrite: {cache}")
    stage.rename(cache)
    print(f"e-GP batch complete: {batch} verified_files={len(paths)}", file=sys.stderr, flush=True)


def run_month(batch: str, raw_root: Path, clean_root: Path, *, collect, publish,
              existing_dir: Path | None = None):
    month = batch_month(batch)
    cache = raw_root / month
    clean_dir = clean_root / month
    if existing_dir is not None:
        raw_files(existing_dir, batch)
        source, collection_status = existing_dir, "existing_local"
    elif cache.exists():
        receipt = json.loads((cache / RECEIPT).read_text(encoding="utf-8"))
        if (receipt.get("source_batch") != batch or receipt.get("catalog") != URL
                or receipt.get("inputs") != source_metadata(raw_files(cache, batch))):
            raise ValueError(f"Download cache does not match its receipt: {cache}")
        source, collection_status = cache, "cached_download"
    elif clean_dir.exists():
        cleaned = json.loads((clean_dir / "manifest.json").read_text(encoding="utf-8"))
        if (cleaned.get("schema"), cleaned.get("source_batch"), cleaned.get("batch_month")) != (
                SCHEMA, batch, month):
            raise ValueError(f"Existing Cleaner manifest does not match {batch}")
        source, collection_status = None, "already_cleaned"
    else:
        cache_raw(cache, raw_root, batch, collect)
        source, collection_status = cache, "downloaded"
    if source is not None:
        clean_dir, cleaner_status = prepare_batch(source, clean_root, batch)
    else:
        cleaner_status = "already_complete"
    return {"source_batch": batch, "batch_month": month, "collection": collection_status,
            "cleaner": cleaner_status, "clean_dir": str(clean_dir), "minio": publish(clean_dir)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", required=True, help="Expected source month, Buddhist-era YYYYMM")
    parser.add_argument("--raw-root", type=Path, default=Path("output/egp-batch-downloads"))
    parser.add_argument("--clean-root", type=Path, default=Path("output/egp-batch-file"))
    parser.add_argument("--existing-dir", type=Path, help="Reuse four already downloaded files")
    parser.add_argument("--env-file", type=Path, help="Existing test MinIO settings")
    parser.add_argument("--headed", action="store_true", help="Show the normal Chromium window")
    parser.add_argument("--timeout-seconds", type=int, default=600)
    args = parser.parse_args(argv)
    if args.timeout_seconds <= 0:
        parser.error("--timeout-seconds must be positive")
    try:
        result = run_month(
            args.batch, args.raw_root, args.clean_root, existing_dir=args.existing_dir,
            collect=lambda stage, batch: collect_official(
                stage, batch, headed=args.headed, timeout_ms=args.timeout_seconds * 1000),
            publish=lambda clean: publish_to_test_minio(clean, args.env_file))
    except Exception as exc:
        print(f"e-GP monthly batch: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
