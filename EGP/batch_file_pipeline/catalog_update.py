"""Date-gated collection of immutable Data Gateway batch revisions."""
from __future__ import annotations

from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from time import monotonic

from .cleaner import SOURCES, batch_month, digest, parse_date, source_metadata
from .monthly import DOWNLOAD_ORDER, URL, RECEIPT, validate_csv, verify_download_name


def _fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(",", ":")).encode()).hexdigest()


def _write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    pending = path.with_suffix(".json.tmp")
    pending.write_text(json.dumps(value, sort_keys=True, ensure_ascii=False, indent=2) + "\n",
                       encoding="utf-8")
    pending.replace(path)


def _read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def normalize_dates(values):
    if set(values) != set(SOURCES):
        raise ValueError("Catalog dates missing/ambiguous: require all four datasets")
    result = {}
    for name, value in values.items():
        if not isinstance(value, str):
            raise ValueError(f"Invalid catalog date: {name}")
        try:
            result[name] = (parse_date(value.strip()) if "/" in value
                            else date.fromisoformat(value.strip()).isoformat())
        except ValueError as exc:
            raise ValueError(f"Invalid catalog date: {name}") from exc
    return result


def _actual_batch(filename, name):
    found = re.search(r"_((?:25|26)[0-9]{4})\.csv$", filename)
    if not found:
        raise ValueError(f"Unknown source batch filename for {name}")
    batch = found.group(1)
    batch_month(batch)
    verify_download_name(filename, SOURCES[name][0], batch)
    return batch


def _selection_path(runtime, run_id):
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("Missing pipeline run ID")
    return runtime / "egp-catalog" / "runs" / (_fingerprint(run_id) + ".json")


def _identity(selection):
    return {key: selection[key] for key in ("source_batch", "catalog_dates", "inputs")}


def _validate_selection(selection):
    normalize_dates(selection["catalog_dates"])
    batch_month(selection["source_batch"])
    if set(selection["inputs"]) != set(SOURCES) or selection["revision"] != _fingerprint(_identity(selection)):
        raise ValueError("Invalid catalog revision identity")


def raw_dir(runtime, selection):
    _validate_selection(selection)
    return runtime / "egp-raw" / "revisions" / selection["revision"] / batch_month(selection["source_batch"])


def clean_dir(runtime, selection):
    _validate_selection(selection)
    return runtime / "egp-clean" / "revisions" / selection["revision"] / batch_month(selection["source_batch"])


def _raw_paths(runtime, selection):
    root = raw_dir(runtime, selection)
    batch = selection["source_batch"]
    paths = {name: root / f"{title}_{batch}.csv" for name, (title, *_) in SOURCES.items()}
    receipt = _read(root / RECEIPT)
    expected = {**_identity(selection), "catalog": URL, "revision": selection["revision"]}
    if receipt != expected or any(not path.is_file() for path in paths.values()):
        raise ValueError("Raw snapshot receipt is missing or does not match revision")
    if source_metadata(paths) != selection["inputs"]:
        raise ValueError("Raw snapshot hash mismatch")
    return paths


def read_selection(runtime, run_id):
    selected = _read(_selection_path(runtime, run_id))
    if selected.get("run_id") != run_id:
        raise ValueError("Catalog selection is for a different run")
    _validate_selection(selected)
    return selected


def _download(stage, dates, name, catalog):
    """Reuse only complete, hash-checked downloads from this exact date snapshot."""
    checkpoint = stage / "download-checkpoint.json"
    saved = _read(checkpoint) if checkpoint.exists() else {"catalog_dates": dates, "inputs": {}}
    if saved.get("catalog_dates") != dates or not isinstance(saved.get("inputs"), dict):
        raise ValueError("Catalog checkpoint dates differ")
    path = stage / (name + ".csv")
    record = saved["inputs"].get(name)
    if record and path.is_file() and path.stat().st_size == record.get("size_bytes") and digest(path) == record.get("sha256"):
        batch = _actual_batch(record["filename"], name)
        print(f"CATALOG_CHECKPOINT_REUSE {name} batch={batch}", flush=True)
        return batch, path
    part = stage / (name + ".csv.part")
    started = monotonic()
    print(f"CATALOG_DOWNLOAD_STARTED {name} date={dates[name]}", flush=True)
    try:
        filename = catalog.fetch(name, part)
        batch = _actual_batch(filename, name)
        validate_csv(part, name)
        part.replace(path)
        record = {"filename": filename, "size_bytes": path.stat().st_size, "sha256": digest(path)}
        saved["inputs"][name] = record
        _write(checkpoint, saved)
    except Exception as exc:
        print(f"CATALOG_DOWNLOAD_FAILED {name} error={type(exc).__name__}"
              f" seconds={monotonic()-started:.2f}", flush=True)
        raise
    print(f"CATALOG_DOWNLOAD_VERIFIED {name} batch={batch} bytes={record['size_bytes']}"
          f" sha256={record['sha256']} seconds={monotonic()-started:.2f}", flush=True)
    return batch, path


def collect_revision(runtime: Path, run_id: str, catalog):
    selection_path = _selection_path(runtime, run_id)
    if selection_path.exists():
        selected = read_selection(runtime, run_id)
        _raw_paths(runtime, selected)
        return selected
    dates = normalize_dates(catalog.dates())
    latest_path = runtime / "egp-catalog" / "published.json"
    previous = _read(latest_path) if latest_path.exists() else None
    previous_paths = _raw_paths(runtime, previous) if previous else {}
    if previous and any(dates[name] < previous["catalog_dates"][name] for name in SOURCES):
        raise ValueError("Catalog date moved backwards; review source before collecting")
    changed = [name for name in DOWNLOAD_ORDER if not previous or dates[name] != previous["catalog_dates"][name]]
    print("CATALOG_DATE_CHECK " + json.dumps({"dates": dates, "changed": changed}), flush=True)
    if not changed:
        selected = {**_identity(previous), "revision": previous["revision"],
                    "run_id": run_id, "status": "unchanged", "previous_revision": previous["revision"],
                    "downloaded_datasets": [], "reused_datasets": list(DOWNLOAD_ORDER)}
        _write(selection_path, selected)
        print(f"CATALOG_UNCHANGED revision={selected['revision']} downloads=0", flush=True)
        return selected

    stage = runtime / "egp-catalog" / "staging" / _fingerprint(dates)
    stage.mkdir(parents=True, exist_ok=True)
    first = changed[0]
    batch, path = _download(stage, dates, first, catalog)
    targets = list(DOWNLOAD_ORDER) if not previous or batch != previous["source_batch"] else changed
    paths = {first: path}
    for name in targets:
        if name == first:
            continue
        actual, path = _download(stage, dates, name, catalog)
        if actual != batch:
            # An incomplete source rollover is not a coherent snapshot, even
            # if all visible dates stay the same on the next run.
            _write(stage / "download-checkpoint.json", {"catalog_dates": dates, "inputs": {}})
            raise ValueError(f"Mixed source batch months ({name}: {actual} vs {batch}); no publication")
        paths[name] = path
    for name in DOWNLOAD_ORDER:
        if name not in paths:
            paths[name] = previous_paths[name]
    if normalize_dates(catalog.dates()) != dates:
        _write(stage / "download-checkpoint.json", {"catalog_dates": dates, "inputs": {}})
        raise ValueError("Catalog dates changed during download; no revision committed")

    # Copy into an immutable snapshot; a failed assembly never exposes a half-month.
    root = runtime / "egp-raw" / "revisions"
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".assemble-", dir=root) as folder:
        assembled = Path(folder) / batch_month(batch)
        assembled.mkdir()
        files = {}
        for name, source in paths.items():
            target = assembled / f"{SOURCES[name][0]}_{batch}.csv"
            shutil.copyfile(source, target)
            validate_csv(target, name)
            files[name] = target
        identity = {"source_batch": batch, "catalog_dates": dates, "inputs": source_metadata(files)}
        revision = _fingerprint(identity)
        selected = {**identity, "revision": revision, "run_id": run_id, "status": "downloaded",
                    "previous_revision": previous["revision"] if previous else None,
                    "downloaded_datasets": targets, "reused_datasets": [n for n in DOWNLOAD_ORDER if n not in targets]}
        _write(assembled / RECEIPT, {**identity, "catalog": URL, "revision": revision})
        final = raw_dir(runtime, selected)
        if final.exists():
            _raw_paths(runtime, selected)
        else:
            final.parent.mkdir(parents=True, exist_ok=True)
            assembled.rename(final)
    _write(selection_path, selected)
    # Staging downloads stay as evidence/resume material until publication validation.
    print(f"CATALOG_REVISION_READY batch={batch} revision={revision}"
          f" new={len(targets)} reused={len(DOWNLOAD_ORDER)-len(targets)}", flush=True)
    return selected


def mark_published(runtime, run_id, result):
    selected = read_selection(runtime, run_id)
    month = batch_month(selected["source_batch"])
    correct_prefix = f"cleaned/egp-batch/{month}/revisions/{selected['revision']}/"
    if result.get("prefix") != correct_prefix or result.get("status") not in ("published", "already_complete"):
        raise ValueError("Cannot mark catalog revision published without matching publication")
    clean = _read(clean_dir(runtime, selected) / "manifest.json")
    if (clean.get("catalog_revision") != selected["revision"]
            or clean.get("inputs") != selected["inputs"]):
        raise ValueError("Cleaner manifest does not match selected revision")
    latest = runtime / "egp-catalog" / "published.json"
    current = _read(latest)["revision"] if latest.exists() else None
    if current not in (selected["previous_revision"], selected["revision"]):
        raise ValueError("A different catalog revision was published; refusing stale pointer")
    if current != selected["revision"]:
        _write(latest, {**selected, "status": "published",
                        "published_at": datetime.now(timezone.utc).isoformat()})


class CatalogPage:
    """Read the named last-updated column, using only visible catalog controls."""
    def __init__(self, page, timeout_ms, check_access):
        self.page = page
        self.timeout_ms = timeout_ms
        self.check_access = check_access
        self.table = page.get_by_role("table").filter(
            has=page.get_by_text("รายการข้อมูล", exact=True))
        self.table.wait_for(timeout=timeout_ms)

    def row(self, name):
        title = SOURCES[name][0]
        label = title if name != "coordinates" else r"ข้อมูลละติจูด\s*ลองติจูด\s*โครงการก่อสร้าง"
        dataset = self.page.get_by_role("cell", name=re.compile(f"^{label}$"))
        row = self.table.get_by_role("row").filter(has=dataset)
        row.wait_for(timeout=self.timeout_ms)
        if row.count() != 1:
            raise ValueError(f"Expected one catalog row for {name}")
        return row

    def dates(self):
        self.check_access()
        header = self.table.get_by_role("row").filter(
            has=self.page.get_by_text("วันที่ปรับปรุงล่าสุด", exact=True))
        if header.count() != 1:
            raise ValueError("Catalog last-updated column not found or ambiguous")
        cells = [value.strip() for value in header.locator("th,td").all_text_contents()]
        if cells.count("วันที่ปรับปรุงล่าสุด") != 1:
            raise ValueError("Catalog last-updated column invalid")
        index = cells.index("วันที่ปรับปรุงล่าสุด")
        values = {}
        for name in DOWNLOAD_ORDER:
            cells = self.row(name).locator("td,th")
            if cells.count() <= index:
                raise ValueError(f"Catalog date cell missing for {name}")
            values[name] = cells.nth(index).inner_text().strip()
        self.check_access()
        return normalize_dates(values)

    def fetch(self, name, part):
        self.check_access()
        icon = self.row(name).get_by_role("img", name="CSV File", exact=True)
        icon.wait_for(timeout=self.timeout_ms)
        if icon.count() != 1:
            raise ValueError(f"Expected one CSV control for {name}")
        try:
            print(f"CATALOG_DOWNLOAD_WAIT {name} timeout_ms={self.timeout_ms}", flush=True)
            with self.page.expect_download(timeout=self.timeout_ms) as event:
                icon.click(timeout=self.timeout_ms)
            download = event.value
            _actual_batch(download.suggested_filename, name)
            print(f"CATALOG_DOWNLOAD_EVENT {name}", flush=True)
            download.save_as(part)
        finally:
            self.check_access()
        return download.suggested_filename
