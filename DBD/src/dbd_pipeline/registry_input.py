"""Validate the source-agnostic JP selection and join misses to all source evidence."""
import csv
import hashlib
import json
from pathlib import Path
import re


def verify_registry_input(manifest_path, manifest_sha=None):
    path = Path(manifest_path)
    data = path.read_bytes()
    if manifest_sha and hashlib.sha256(data).hexdigest() != manifest_sha:
        raise ValueError("Registry manifest SHA mismatch")
    m = json.loads(data)
    if m.get("schema") != "common-identifier-selection-v1" or m.get("identifier_type") != "th.dbd.jp_no":
        raise ValueError("Expected common JP Registry selection")
    identity = (json.dumps({"identifier_type": m["identifier_type"], "contributions": m["contributions"]},
                           ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode()
    if hashlib.sha256(identity).hexdigest() != m["selection_id"]:
        raise ValueError("Registry selection hash mismatch")
    for name in ("jp_no.csv", "provenance.csv"):
        d = m["files"][name]
        target = path.parent / name
        with target.open("rb") as f:
            actual = hashlib.file_digest(f, "sha256").hexdigest()
        if target.stat().st_size != d["bytes"] or actual != d["sha256"]:
            raise ValueError(f"Registry input SHA/size mismatch: {name}")
    with (path.parent / "jp_no.csv").open(encoding="utf-8-sig", newline="") as f:
        ids = [row["jp_no"] for row in csv.DictReader(f)]
    with (path.parent / "provenance.csv").open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        observed, count = set(), 0
        for r in reader:
            if r["identifier_type"] != "th.dbd.jp_no" or not all(r[k] for k in
                    ("source_id", "source_record_id", "source_artifact_key", "source_row")):
                raise ValueError("Invalid Registry JP provenance")
            observed.add(r["identifier_value"])
            count += 1
    if (not all(re.fullmatch(r"[0-9]{13}", x) for x in ids) or ids != sorted(set(ids))
            or observed != set(ids) or len(ids) != m["unique_count"] or len(ids) != m["files"]["jp_no.csv"]["rows"]
            or count != m["observation_count"] or count != m["files"]["provenance.csv"]["rows"]):
        raise ValueError("Registry selection or provenance row count/IDs mismatch")
    return m


def write_no_match_trace(manifest_path, tax_ids, target, manifest_sha=None, *, statuses=None):
    m = verify_registry_input(manifest_path, manifest_sha)
    wanted = set(tax_ids)
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    pending = target.with_suffix(".csv.tmp")
    linked, count = set(), 0
    with (Path(manifest_path).parent / "provenance.csv").open(encoding="utf-8-sig", newline="") as f, pending.open(
            "w", encoding="utf-8-sig", newline="") as output:
        reader = csv.DictReader(f)
        writer = csv.DictWriter(output, fieldnames=reader.fieldnames + ["lookup_status", "registry_selection_id"])
        writer.writeheader()
        for row in reader:
            if row["identifier_value"] in wanted:
                linked.add(row["identifier_value"])
                status = statuses[row["identifier_value"]] if statuses is not None else "no_exact_match"
                writer.writerow({**row, "lookup_status": status, "registry_selection_id": m["selection_id"]})
                count += 1
    if linked != wanted:
        raise ValueError("Registry misses do not match pinned input")
    pending.replace(target)
    return {"lookup_ids": len(wanted), "linked_ids": len(linked), "linked_observations": count, "report": str(target)}
