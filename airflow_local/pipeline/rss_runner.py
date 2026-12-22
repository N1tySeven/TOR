"""RSS branch of the manual integration DAG. Source is mounted read-only."""
from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from datetime import date
from pathlib import Path


def select_departments(clean: Path, requested: str, expected_revision=None):
    manifest_bytes = (clean / "manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    csv_path = clean / "dept_code.csv"
    raw = csv_path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if (manifest.get("batch_month") != clean.name
            or manifest["output_files"]["dept_code.csv"]["sha256"] != sha):
        raise ValueError("Cleaner department CSV failed provenance check")
    if expected_revision is not None and manifest.get("catalog_revision") != expected_revision:
        raise ValueError("RSS Cleaner manifest does not match selected catalog revision")
    with csv_path.open(encoding="utf-8-sig", newline="") as f:
        codes = {row["dept_code"].strip() for row in csv.DictReader(f)}
    supported = {code for code in codes if re.fullmatch(r"[0-9]{4,5}", code)}
    selected = list(dict.fromkeys(requested.split(","))) if requested else []
    if not 1 <= len(selected) <= 2 or not set(selected) <= supported:
        raise ValueError("Select 1-2 valid department codes present in the Cleaner CSV")
    return selected, {
        "batch_month": clean.name, "selected": selected,
        "unsupported_codes": sorted(codes - supported),
        "supported_count": len(supported),
        "not_selected_count": len(supported - set(selected)),
        "dept_code_sha256": sha,
        "cleaner_manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        **({"catalog_revision": manifest["catalog_revision"]} if "catalog_revision" in manifest else {}),
    }


def command_for(mode, runtime: Path, month, day, departments, types, retry_mode, *, clean_dir=None,
                expected_revision=None):
    if mode not in ("fixtures", "live") or retry_mode not in ("resume", "recheck"):
        raise ValueError("Invalid RSS mode")
    cmd = [sys.executable, "-B", "-m", "rss_pipeline.run", "--minio",
           "--runtime-root", str(runtime / "rss"), "--mode", retry_mode]
    if mode == "fixtures":
        return cmd
    if (date.fromisoformat(day).isoformat() != day
            or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month)
            or types not in ("15", "D0", "15,D0")):
        raise ValueError("Invalid RSS date, batch or announcement types")
    clean = clean_dir if clean_dir is not None else runtime / "egp-clean" / month
    if clean.name != month:
        raise ValueError("RSS Cleaner path does not match selected batch month")
    selected, report = select_departments(clean, departments, expected_revision)
    handoff = runtime / "rss" / "handoffs" / day / uuid.uuid4().hex
    handoff.mkdir(parents=True)
    csv_path = handoff / "dept_code.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["dept_code"])
        writer.writerows([code] for code in selected)
    report.update({"day": day, "types": types.split(","), "mode": retry_mode})
    (handoff / "selection.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"RSS selection: {handoff / 'selection.json'}", flush=True)
    return cmd + ["--live", "--date", day, "--dept-csv", str(csv_path),
                  "--types", *types.split(",")]


def run_rss():
    mode = os.environ.get("PIPELINE_RSS_MODE", "off")
    if mode == "off":
        print("RSS disabled (manual opt-in).", flush=True)
        return 0
    from dotenv import dotenv_values

    source = Path(os.environ["PIPELINE_RSS_SOURCE"])
    if not (source / "rss_pipeline" / "run.py").is_file():
        raise ValueError("RSS source mount missing; enable compose.rss.yaml")
    settings = dotenv_values(os.environ["PIPELINE_RSS_MINIO_ENV"], encoding="utf-8-sig")
    access, secret = settings.get("MINIO_ACCESS_KEY"), settings.get("MINIO_SECRET_KEY")
    if not access or not secret:
        raise ValueError("RSS test MinIO credentials missing")
    endpoint = os.environ["PIPELINE_RSS_MINIO_ENDPOINT"]
    tls = os.environ.get("PIPELINE_RSS_MINIO_TLS", "1")
    if tls not in ("0", "1"):
        raise ValueError("Invalid RSS MinIO TLS setting")
    child_env = dict(os.environ, RSS_MINIO_ENDPOINT=endpoint, RSS_MINIO_TLS=tls,
                     RSS_MINIO_ACCESS_KEY=access, RSS_MINIO_SECRET_KEY=secret)
    batch = os.environ["PIPELINE_BATCH"]
    if not re.fullmatch(r"(25|26)[0-9]{2}(0[1-9]|1[0-2])", batch):
        raise ValueError("Invalid batch")
    month = f"{int(batch[:4])-543:04d}-{batch[4:]}"
    runtime = Path(os.environ["PIPELINE_RUNTIME"])
    clean = None
    revision = None
    from pipeline_runner import catalog_mode
    if catalog_mode():
        sys.path.insert(0, str(Path(__file__).absolute().parent.parent))
        from EGP.batch_file_pipeline.catalog_update import clean_dir, read_selection
        selected = read_selection(runtime, os.environ["PIPELINE_RUN_ID"])
        clean = clean_dir(runtime, selected)
        month = clean.name
        revision = selected["revision"]
    cmd = command_for(mode, runtime, month,
                      os.environ.get("PIPELINE_RSS_DATE", ""),
                      os.environ.get("PIPELINE_RSS_DEPARTMENTS", ""),
                      os.environ.get("PIPELINE_RSS_TYPES", "15,D0"),
                      os.environ.get("PIPELINE_RSS_RETRY_MODE", "resume"), clean_dir=clean,
                      expected_revision=revision)
    return subprocess.run(cmd, cwd=source, env=child_env, check=False).returncode


if __name__ == "__main__":
    sys.exit(run_rss())
