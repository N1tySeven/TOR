"""Source-agnostic immutable identifier contributions and pinned selections."""
from __future__ import annotations
import csv
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from split_handoff import HandoffStore, payload, sha
from EGP.batch_file_pipeline.cleaner import digest

JP = "th.dbd.jp_no"
DEPT = "th.egp.dept_code"
SUB = "th.egp.sub_dept_code"
TYPES = {JP: "jp_no", DEPT: "dept_code", SUB: "sub_dept_code"}
SCHEMA = "common-identifier-contribution-v1"
SELECTION = "common-identifier-selection-v1"
FIELDS = ("identifier_type", "identifier_value", "parent_identifier_type", "parent_identifier_value",
          "source_id", "source_partition", "source_revision", "source_record_id", "role",
          "source_bucket", "source_artifact_key", "source_row", "origin_file", "origin_row")


class RegistryStore(HandoffStore):
    def keys(self):
        if not self.client.bucket_exists(self.bucket):
            return []
        return [o.object_name for o in self.client.list_objects(self.bucket, prefix="identifiers/", recursive=True)]


def segment(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value):
        raise ValueError("Invalid Registry path segment")
    return value


def identifier(kind, value):
    if kind not in TYPES or not isinstance(value, str):
        raise ValueError("Unknown identifier type or non-string identifier")
    value = value.strip()
    pattern = r"[0-9]{13}" if kind == JP else r"[A-Za-z]?[0-9]{1,32}"
    if not re.fullmatch(pattern, value):
        raise ValueError(f"Invalid {kind} identifier")
    return value.upper()


def normalize(kind, source, partition, revision, row):
    value = identifier(kind, row.get("identifier_value"))
    parent = row.get("parent_identifier_value", "")
    if kind == SUB:
        parent = identifier(DEPT, parent)
    elif parent:
        raise ValueError("Only sub-department identifiers have a parent")
    required = ("source_record_id", "source_artifact_key", "source_row")
    if any(not isinstance(row.get(k), str) or not row[k].strip() for k in required):
        raise ValueError("Identifier observation needs source record, artifact and row")
    result = {k: row.get(k, "") for k in FIELDS}
    result.update(identifier_type=kind, identifier_value=value, source_id=source,
                  source_partition=partition, source_revision=revision,
                  parent_identifier_type=DEPT if kind == SUB else "", parent_identifier_value=parent)
    if not all(isinstance(v, str) for v in result.values()):
        raise ValueError("Registry fields must be strings")
    return result


def publish(store, kind, source, partition, revision, rows):
    if kind not in TYPES:
        raise ValueError("Unknown registry identifier type")
    prefix = f"identifiers/{kind}/{segment(source)}/{segment(partition)}/{segment(revision)}/"
    with TemporaryDirectory() as folder:
        path = Path(folder) / "identifiers.csv"
        count = 0
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS, lineterminator="\n")
            writer.writeheader()
            for row in rows:
                writer.writerow(normalize(kind, source, partition, revision, row))
                count += 1
        descriptor = {"key": prefix + "identifiers.csv", "sha256": digest(path),
                      "bytes": path.stat().st_size, "rows": count}
        manifest = {"schema": SCHEMA, "identifier_type": kind, "source_id": source,
                    "source_partition": partition, "source_revision": revision, "data": descriptor}
        raw = payload(manifest)
        ready = payload({"schema": SCHEMA, "manifest_sha256": sha(raw)})
        writes = [(descriptor["key"], path, descriptor["sha256"], "text/csv"),
                  (prefix + "manifest.json", raw, sha(raw), "application/json"),
                  (prefix + "_READY", ready, sha(ready), "application/json")]
        existing_ready = store.sha256(prefix + "_READY")
        missing = []
        for key, value, checksum, mime in writes:
            found = store.sha256(key)
            if found is None:
                missing.append((key, value, checksum, mime))
            elif found != checksum:
                raise ValueError(f"Immutable registry SHA conflict: {key}")
        if existing_ready and missing:
            raise ValueError("Committed Registry contribution has missing objects")
        for key, value, checksum, mime in missing:
            store.put(key, value, mime)
            if store.sha256(key) != checksum:
                raise ValueError("Registry upload SHA mismatch")
    return {"prefix": prefix, "uploaded": len(missing), "rows": count}


def discover(store, kind):
    if kind not in TYPES:
        raise ValueError("Unknown registry type")
    found = []
    for key in sorted(store.keys()):
        if not key.startswith(f"identifiers/{kind}/") or not key.endswith("/_READY"):
            continue
        prefix = key.removesuffix("_READY")
        raw = store.read(prefix + "manifest.json")
        manifest = json.loads(raw)
        marker = json.loads(store.read(key))
        actual_prefix = (f"identifiers/{kind}/{segment(manifest['source_id'])}/"
                         f"{segment(manifest['source_partition'])}/{segment(manifest['source_revision'])}/")
        d = manifest["data"]
        if (prefix != actual_prefix or manifest.get("schema") != SCHEMA
                or manifest.get("identifier_type") != kind
                or marker != {"schema": SCHEMA, "manifest_sha256": sha(raw)}
                or d.get("key") != prefix + "identifiers.csv"
                or not re.fullmatch(r"[a-f0-9]{64}", d.get("sha256", ""))
                or not isinstance(d.get("bytes"), int) or d["bytes"] <= 0
                or not isinstance(d.get("rows"), int) or d["rows"] < 0):
            raise ValueError("Invalid Registry manifest or _READY")
        found.append({"manifest_key": prefix + "manifest.json", "manifest_sha256": sha(raw), "manifest": manifest})
    return found


def select(store, kind, root):
    contributions = discover(store, kind)
    refs = [{"bucket": store.bucket, "manifest_key": c["manifest_key"],
             "manifest_sha256": c["manifest_sha256"]} for c in contributions]
    selection_id = sha(payload({"identifier_type": kind, "contributions": refs}))
    parent = Path(root) / kind
    parent.mkdir(parents=True, exist_ok=True)
    final = parent / selection_id
    unique, relationships = set(), set()
    total = 0
    with TemporaryDirectory(dir=parent, prefix=".selection-") as temp:
        stage = Path(temp) / "selection"
        stage.mkdir()
        evidence = stage / "provenance.csv"
        with evidence.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=FIELDS, lineterminator="\n")
            writer.writeheader()
            for index, contribution in enumerate(contributions):
                m = contribution["manifest"]
                d = m["data"]
                data = Path(temp) / f"contribution-{index}.csv"
                store.download(d["key"], data)
                if data.stat().st_size != d["bytes"] or digest(data) != d["sha256"]:
                    raise ValueError("Registry contribution SHA/size mismatch")
                count = 0
                with data.open(encoding="utf-8", newline="") as f:
                    reader = csv.DictReader(f)
                    if tuple(reader.fieldnames or ()) != FIELDS:
                        raise ValueError("Registry contribution schema mismatch")
                    for row in reader:
                        verified = normalize(kind, m["source_id"], m["source_partition"], m["source_revision"], row)
                        if row != verified:
                            raise ValueError("Noncanonical or inconsistent Registry row")
                        value = row["identifier_value"]
                        unique.add(value)
                        if kind == SUB:
                            relationships.add((value, row["parent_identifier_value"]))
                        writer.writerow(row)
                        count += 1
                if count != d["rows"]:
                    raise ValueError("Registry contribution row count mismatch")
                total += count
        # Internal consumer view: only the identifier column, independent of source.
        name = TYPES[kind] + ".csv"
        with (stage / name).open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow([TYPES[kind]])
            w.writerows((v,) for v in sorted(unique))
        files = {name: len(unique), "provenance.csv": total}
        if kind == SUB:
            with (stage / "relationships.csv").open("w", encoding="utf-8", newline="") as f:
                w = csv.writer(f, lineterminator="\n")
                w.writerow(["sub_dept_code", "dept_code"])
                w.writerows(sorted(relationships))
            files["relationships.csv"] = len(relationships)
        manifest = {"schema": SELECTION, "selection_id": selection_id, "identifier_type": kind,
                    "contributions": refs, "unique_count": len(unique), "observation_count": total,
                    "files": {n: {"sha256": digest(stage / n), "bytes": (stage / n).stat().st_size, "rows": k}
                              for n, k in files.items()}}
        (stage / "manifest.json").write_bytes(payload(manifest))
        if final.exists():
            if ((final / "manifest.json").read_bytes() != payload(manifest)
                    or any(not (final / n).is_file() or digest(final / n) != d["sha256"]
                           for n, d in manifest["files"].items())):
                raise ValueError("Local Registry selection conflicts with pinned snapshot")
        else:
            stage.rename(final)
    return {**manifest, "directory": str(final)}


def egp_observations(clean, kind, bucket, prefix):
    files = (("contracts.csv", "contractor_tax_id", "contractor_type", "contractor"),
             ("bidders.csv", "bidder_tax_id", "bidder_type", "bidder")) if kind == JP else (
             ("projects.csv", "dept_code" if kind == DEPT else "sub_dept_code", "", "department"),)
    eligible = set()
    if kind == JP:
        with (clean / "jp_no.csv").open(encoding="utf-8-sig", newline="") as f:
            eligible = {row["jp_no"] for row in csv.DictReader(f)}
    rejected = 0
    for name, field, company_type, role in files:
        with (clean / name).open(encoding="utf-8-sig", newline="") as f:
            for line, row in enumerate(csv.DictReader(f), 2):
                value = row.get(field, "")
                if not value or (kind == JP and (value not in eligible or row[company_type] != "นิติบุคคล")):
                    continue
                parent = row.get("dept_code", "") if kind == SUB else ""
                try:
                    identifier(kind, value)
                    if kind == SUB:
                        identifier(DEPT, parent)
                except ValueError:
                    rejected += 1
                    continue
                yield {"identifier_value": value, "parent_identifier_value": parent, "source_record_id": row["project_id"],
                       "source_bucket": bucket, "source_artifact_key": prefix + name, "source_row": str(line),
                       "role": role, "origin_file": row.get("source_file", ""), "origin_row": row.get("source_row", "")}
    print(f"REGISTRY_ADAPTER_REJECTED type={kind} count={rejected}", flush=True)
