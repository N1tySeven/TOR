"""Local-only EGP Cleaner -> identifier-linked DBD/RSS -> SILO Artifact v2 E2E.

All source files are generated synthetic fixtures. The script refuses any
endpoint other than the isolated loopback/object-store lab endpoints.
"""
import csv
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import uuid

from minio import Minio

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "DBD" / "ingestion_pipeline"))

from core import models as dbd_models  # noqa: E402
from EGP.batch_file_pipeline.cleaner import prepare_batch  # noqa: E402
from artifact_batch_v2 import publish_batch_resumable  # noqa: E402
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key  # noqa: E402
from artifact_v2_adapter import from_source_record  # noqa: E402
import identifier_registry  # noqa: E402


def _load_model_module(module_name, path):
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load ingestion model module: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


rss_models = _load_model_module(
    "artifact_v2_rss_ingestion_models", ROOT / "rss-source" / "ingestion_model" / "core" / "models.py")


def _write_source(path, header, *rows):
    path.write_text("\n".join((header, *rows)) + "\n", encoding="utf-8-sig")


def _prepare_csv_fixture(root):
    source = root / "source"
    output = root / "clean"
    source.mkdir(parents=True, exist_ok=True)
    _write_source(
        source / "ข้อมูลโครงการที่ทำสัญญา_256910.csv",
        "เลขที่โครงการ|ชื่อโครงการ|ประเภทหน่วยงานภาครัฐ|รหัสหน่วยงาน|ชื่อหน่วยงาน|รหัสหน่วยงานย่อย|ชื่อหน่วยงานย่อย|ตำบลของหน่วยงานย่อย|อำเภอของหน่วยงานย่อย|จังหวัดของหน่วยงานย่อย|วันที่ประกาศจัดซื้อจัดจ้าง|วงเงินงบประมาณ|ราคากลาง|วิธีการจัดซื้อจัดจ้าง|ประเภทการจัดซื้อจัดจ้าง|เลขประจำตัวผู้เสียภาษีอากรคู่สัญญา|ชื่อคู่สัญญา|มูลค่าสัญญา|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ|วันที่ลงนามในสัญญา|วันที่เริ่มต้น_สิ้นสุดสัญญา|ประเภทคู่สัญญา",
        "69000000001|งานถนน fixture|รัฐ|0030|หน่วยงาน fixture|003001|หน่วยย่อย fixture|ตำบล|อำเภอ|จังหวัด||1000.50||e-bidding|งานจ้าง|0123456789012|บริษัท fixture|450.00|00001|ส.1|01/10/2569|02/10/2569-03/10/2569|นิติบุคคล",
    )
    _write_source(
        source / "ข้อมูลผู้เสนอราคาของโครงการที่ทำสัญญา_256910.csv",
        "เลขที่โครงการ|ลำดับที่|รายการพิจารณา|เลขประจำตัวผู้เสียภาษีผู้เสนอราคา|ชื่อผู้เสนอราคา|ราคาที่เสนอ|ประเภทผู้ค้า",
        "69000000001|1|รายการ fixture|0234567890123|ผู้เสนอราคา fixture|390.00|นิติบุคคล",
    )
    _write_source(
        source / "ข้อมูลละติจูดลองติจูดโครงการก่อสร้าง_256910.csv",
        "เลขที่โครงการ|ประเภทพิกัด|ลำดับ|ละติจูด|ลองติจูด",
        "69000000001|จุด|1|13.5|100.5",
    )
    _write_source(
        source / "ข้อมูลโครงการที่เสร็จสิ้นเรียบร้อยแล้ว_256910.csv",
        "เลขที่โครงการ|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ",
        "69000000001|00001|ส.1",
    )
    clean, status = prepare_batch(source, output, "256910")
    return source, clean, status


def _egp_batch_record(clean):
    cleaner_manifest = json.loads((clean / "manifest.json").read_text(encoding="utf-8"))
    with (clean / "projects.csv").open(encoding="utf-8", newline="") as stream:
        projects = list(csv.DictReader(stream))
    with (clean / "jp_no.csv").open(encoding="utf-8", newline="") as stream:
        jp_nos = [row["jp_no"] for row in csv.DictReader(stream)]
    with (clean / "dept_code.csv").open(encoding="utf-8", newline="") as stream:
        dept_codes = [row["dept_code"] for row in csv.DictReader(stream)]
    if len(projects) != 1 or "0123456789012" not in jp_nos or "0030" not in dept_codes:
        raise AssertionError("Cleaner fixture did not produce expected project/identifier handoffs")
    project_id, jp_no, dept_code = projects[0]["project_id"], "0123456789012", "0030"
    entries, paths = [], {}
    for name, descriptor in sorted(cleaner_manifest["output_files"].items()):
        path = clean / name
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != descriptor["sha256"]:
            raise ValueError(f"Cleaner output SHA mismatch: {name}")
        occurrence = "egp-" + name.replace(".csv", "")
        entries.append(ArtifactEntry(
            occurrence, "cleaned_dataset", name, f"datagateway://256910/{name}",
            path.stat().st_size, digest, blob_key(digest),
            {"project_id": project_id, "jp_no": jp_no, "dept_code": dept_code},
        ))
        paths[occurrence] = path
    version = "rv-" + hashlib.sha256((cleaner_manifest["schema"] + cleaner_manifest["source_batch"]
                                      + "".join(e.sha256 for e in entries)).encode()).hexdigest()[:32]
    record = RecordManifest(
        "egp-batch", cleaner_manifest["batch_month"], cleaner_manifest["source_batch"], version,
        tuple(entries), metadata={
            "artifact_stage": "cleaned_dataset", "cleaner_schema": cleaner_manifest["schema"],
            "project_ids": [project_id], "jp_no_values": jp_nos, "dept_code_values": dept_codes,
            "fixture_only": True,
        },
    )
    return record, paths, project_id, jp_no, dept_code


def _source_record(source, record_id, partition, record_type, run_id, artifacts, paths,
                   *, entity_refs, source_metadata, model=None):
    model = model or dbd_models
    version = model.build_record_version_id(
        source, record_id, "artifact-v2-fixture-v1",
        [(name, hashlib.sha256(path.read_bytes()).hexdigest()) for name, path in artifacts.items()],
    )
    values = []
    for name, path in artifacts.items():
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        values.append(model.RawArtifact(
            artifact_id=model.build_artifact_id(source, record_id, version, name, digest),
            source_id=source, source_record_id=record_id, record_version_id=version,
            logical_artifact_key=name, declared_media_type="application/pdf",
            detected_media_type="application/pdf", size_bytes=path.stat().st_size,
            sha256=digest, storage_key=model.build_artifact_storage_key(
                source_id=source, partition_key=partition, source_record_id=record_id,
                record_version_id=version, logical_artifact_key=name),
            retrieved_at="2026-12-29T00:00:00Z", original_filename=path.name,
        ))
    record = model.SourceRecord(
        source, record_id, record_type, version, partition, "logical_date", run_id,
        "2026-12-29T00:00:00Z", tuple(values), {**source_metadata, "fixture_only": True},
    )
    return from_source_record(record, paths, entity_refs=entity_refs)


def _materialize_dbd_fixture(root, jp_no, pdf_bytes):
    """Create a synthetic DBD observation, then use DBD's real materializer."""
    sys.path.insert(0, str(ROOT / "DBD" / "src"))
    from dbd_pipeline.normalization import canonical, fingerprint, normalize
    from dbd_pipeline.storage import materialize

    partition = "2026-10-29"
    checked_at = "2026-12-29T00:00:00Z"
    observation_id = "a" * 32
    raw = {
        "contents": [{"jpNo": jp_no, "jpName": "บริษัท fixture", "jpTypeCode": "0100"}],
        "details": {
            "profile": {"jpNo": jp_no, "jpName": "บริษัท fixture", "jpTypeCode": "0100",
                        "capAmt": "1000.00", "regDate": [2560, 1, 1]},
            "committees": [{"cmtNo": "1", "firstName": "Fixture"}],
            "sign_committees": [{"signDescription": "กรรมการลงนาม"}],
        },
    }
    company = normalize(raw, jp_no)
    directory = Path(root) / "dbd-source" / partition / jp_no / observation_id
    directory.mkdir(parents=True, exist_ok=True)
    bodies = {
        "raw.json": canonical(raw).encode("utf-8"),
        "company.json": canonical(company).encode("utf-8"),
        "profile.pdf": bytes(pdf_bytes),
    }
    for name, body in bodies.items():
        (directory / name).write_bytes(body)
    manifest = {
        "schema_version": "dbd-observation-v1",
        "tax_id": jp_no,
        "date": partition,
        "checked_at": checked_at,
        "observation_id": observation_id,
        "content_hash": fingerprint(company),
        "previous_hash": None,
        "files": {name: hashlib.sha256(body).hexdigest() for name, body in bodies.items()},
    }
    manifest_path = directory / "manifest.json"
    manifest_path.write_text(canonical(manifest), encoding="utf-8")
    return materialize(manifest_path, partition)


def _dbd_sqlite_snapshot(root, record, paths):
    """Build DBD's existing structured SQLite export as a separate derived record."""
    import sqlite3
    from dbd_pipeline.sqlite_export import import_observations

    if record.source_id != "dbd-datawarehouse" or not paths:
        raise ValueError("A materialized DBD observation is required for the SQLite fixture")
    observation_dir = Path(next(iter(paths.values()))).parent
    input_root = observation_dir.parents[2]
    root = Path(root).resolve()
    output_root = root / "dbd-structured"
    if output_root.is_symlink():
        raise ValueError("Refusing a symlinked DBD fixture SQLite output directory")
    output_root.mkdir(parents=True, exist_ok=True)
    if output_root.resolve().parent != root:
        raise ValueError("DBD fixture SQLite output escaped its fixture root")
    # Recreate only this generated fixture database. DBD's importer is an
    # upsert-oriented production tool; importing twice into one SQLite file
    # can change page/free-list layout despite identical logical rows. A fresh
    # file keeps the downstream Artifact v2 content hash stable for resume.
    sqlite_path = output_root / f"{record.partition_key}.sqlite3"
    for generated in (sqlite_path, Path(str(sqlite_path) + "-wal"), Path(str(sqlite_path) + "-shm")):
        if generated.is_symlink():
            raise ValueError("Refusing a symlinked DBD fixture SQLite output file")
        if generated.exists():
            if not generated.is_file():
                raise ValueError("DBD fixture SQLite output path is not a regular file")
            generated.unlink()
    stats = import_observations(input_root, output_root, record.partition_key, [observation_dir])
    db = sqlite3.connect(sqlite_path)
    try:
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        foreign_key_errors = db.execute("PRAGMA foreign_key_check").fetchall()
    finally:
        db.close()
    if integrity != "ok" or foreign_key_errors or stats.get("malformed_folders", 0):
        raise ValueError("DBD fixture SQLite snapshot failed integrity/quality gate")
    digest = hashlib.sha256(sqlite_path.read_bytes()).hexdigest()
    occurrence = f"dbd-sqlite-{record.partition_key}-{digest[:12]}"
    entry = ArtifactEntry(
        occurrence_id=occurrence, role="structured_sqlite_snapshot",
        original_name="structured-data.sqlite3",
        source_locator=f"dbd-structured://{record.partition_key}/{digest}",
        size_bytes=sqlite_path.stat().st_size, sha256=digest, blob_key=blob_key(digest),
        entity_refs={"jp_no": record.source_record_id},
    )
    manifest = RecordManifest(
        source="dbd-datawarehouse-structured", partition=record.partition_key,
        record_id=record.partition_key, version="rv-" + digest, artifacts=(entry,),
        metadata={"artifact_stage": "structured_sqlite_snapshot",
                  "schema_version": "dbd-structured-sqlite-v1",
                  "source_record_ids": [record.source_record_id],
                  "imported_observations": stats.get("observations", stats.get("observation_folders", 0)),
                  "sqlite_integrity_check": integrity},
    )
    return manifest, {occurrence: sqlite_path}


def _materialize_rss_fixture(root, project_id, dept_code, pdf_bytes):
    """Stage an RSS bundle and materialize it through the production connector."""
    sys.path.insert(0, str(ROOT / "rss-source"))
    from connector.connectors.egp_rss.connector import RSSConnector
    from types import SimpleNamespace
    from rss_pipeline.bundles import stage_bundle
    import rss_pipeline.bundles as rss_bundles
    from rss_pipeline.identity import SOURCE
    from unittest.mock import patch

    partition = "2026-10-29"
    item = {
        "project_id": project_id,
        "type": "OA",
        "dept_id": dept_code,
        "day": partition,
        "title": "Fixture RSS announcement",
        "description": "Synthetic RSS fixture only",
        "guid": f"urn:fixture:{project_id}:OA",
    }
    url = f"https://fixture.invalid/{project_id}/notice.pdf"
    root = Path(root) / "rss-source-bundles"
    # Rebuilding a deleted fixture must preserve the exact manifest metadata so
    # a warm-resume receipt proves the same immutable source observation.
    with patch.object(rss_bundles, "utc_now_iso", lambda: f"{partition}T00:00:00Z"):
        path = stage_bundle(item, {url: bytes(pdf_bytes)}, root)
    context = SimpleNamespace(source_id=SOURCE, partition_key=partition,
                              partition_kind="logical_date", run_id="fixture-rss-1")
    connector = RSSConnector(root, Path(root) / "unused-state.sqlite3")
    materialized = connector.load(context, path)
    return materialized.record, dict(materialized.artifact_paths)


def _read_object(client, bucket, key):
    response = client.get_object(bucket, key)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _publish_and_select_registry(client, bucket, clean, egp_record):
    store = identifier_registry.RegistryStore(client, bucket)
    store.ensure()
    revision = hashlib.sha256((egp_record.version + "\n").encode()).hexdigest()
    source_artifact_prefix = record_key(
        egp_record.source, egp_record.partition, egp_record.record_id, egp_record.version) + "#"
    for kind in (identifier_registry.JP, identifier_registry.DEPT):
        rows = identifier_registry.egp_observations(clean, kind, bucket, source_artifact_prefix)
        result = identifier_registry.publish(
            store, kind, "egp-batch", egp_record.partition, revision, rows)
        if result["rows"] <= 0:
            raise AssertionError(f"Fixture Registry contribution is empty: {kind}")
    selected = {}
    for kind in (identifier_registry.JP, identifier_registry.DEPT):
        selected[kind] = identifier_registry.select(store, kind, clean.parent / "registry-selection")
    jp_file = Path(selected[identifier_registry.JP]["directory"]) / "jp_no.csv"
    dept_file = Path(selected[identifier_registry.DEPT]["directory"]) / "dept_code.csv"
    with jp_file.open(encoding="utf-8", newline="") as stream:
        jp_values = [row["jp_no"] for row in csv.DictReader(stream)]
    with dept_file.open(encoding="utf-8", newline="") as stream:
        dept_values = [row["dept_code"] for row in csv.DictReader(stream)]
    if "0123456789012" not in jp_values or "0030" not in dept_values:
        raise AssertionError("Common Identifier Registry selection lost fixture IDs")
    return jp_values, dept_values, selected


def _connection():
    endpoint = os.environ.get("ARTIFACT_V2_TEST_ENDPOINT", "127.0.0.1:39100")
    if endpoint not in {"127.0.0.1:39100", "localhost:39100", "object-store:9000"}:
        raise SystemExit("Refusing non-lab SILO endpoint")
    access_key = os.environ.get("ARTIFACT_V2_TEST_ACCESS_KEY") or os.environ.get("MINIO_ROOT_USER")
    secret_key = os.environ.get("ARTIFACT_V2_TEST_SECRET_KEY") or os.environ.get("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise SystemExit("Set fixture-only SILO credentials in the isolated lab environment")
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
    bucket = os.environ.get("ARTIFACT_V2_TEST_BUCKET", "artifact-v2-e2e-fixture")
    if not bucket.startswith("artifact-v2-e2e-") or not bucket.replace("-", "").isalnum():
        raise SystemExit("Refusing non-fixture bucket")
    return endpoint, client, bucket


def _ensure_bucket(client, bucket):
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)


def _root_from_args(root):
    value = root or os.environ.get("ARTIFACT_V2_E2E_ROOT")
    if not value:
        raise SystemExit("Set ARTIFACT_V2_E2E_ROOT or pass --root")
    return Path(value).resolve()


def prepare_fixture(root):
    root = Path(root).resolve()
    _invalidate_fixture_markers(root)
    _, clean, status = _prepare_csv_fixture(root)
    egp, _, project_id, jp_no, dept_code = _egp_batch_record(clean)
    print(json.dumps({"step": "prepare", "status": status, "project_id": project_id,
                      "jp_no": jp_no, "dept_code": dept_code, "record_version": egp.version},
                     ensure_ascii=False, sort_keys=True))


def _atomic_json(path, value):
    path = Path(path)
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


def _invalidate_fixture_markers(root):
    root = Path(root).resolve()
    for name in ("artifact-v2-complete.json", "artifact-v2-cleanup-complete.json"):
        path = root / name
        if path.is_symlink():
            raise ValueError(f"Unsafe fixture marker symlink: {name}")
        path.unlink(missing_ok=True)


def _input_fingerprint(root, selected):
    cleaner_manifest = Path(root) / "clean" / "2026-10" / "manifest.json"
    selection = {
        "cleaner_manifest_sha256": hashlib.sha256(cleaner_manifest.read_bytes()).hexdigest(),
        "jp_selection": selected[identifier_registry.JP]["selection_id"],
        "dept_selection": selected[identifier_registry.DEPT]["selection_id"],
    }
    return hashlib.sha256(json.dumps(selection, sort_keys=True).encode()).hexdigest()


def publish_registry(client, bucket, root):
    _, clean, status = _prepare_csv_fixture(root)
    egp, _, project_id, jp_no, dept_code = _egp_batch_record(clean)
    _ensure_bucket(client, bucket)
    jp_values, dept_values, selected = _publish_and_select_registry(client, bucket, clean, egp)
    if jp_no not in jp_values or dept_code not in dept_values:
        raise AssertionError("DBD/RSS IDs were not selected through the common registry")
    print(json.dumps({"step": "registry", "status": "passed", "project_id": project_id,
                      "jp_no": jp_no, "dept_code": dept_code,
                      "jp_selection": selected[identifier_registry.JP]["selection_id"],
                      "dept_selection": selected[identifier_registry.DEPT]["selection_id"]},
                     ensure_ascii=False, sort_keys=True))


def _staged_records_path(root):
    return Path(root).resolve() / "staged-artifact-v2-records.json"


def _write_staged_records(root, *, cleaner_status, project_id, jp_no, dept_code, selected, records):
    root = Path(root).resolve()
    staged = []
    for manifest, contents in records:
        paths = {}
        for occurrence, source in contents.items():
            if not isinstance(source, Path):
                raise TypeError("Fixture staged artifacts must be materialized as local files")
            source = source.resolve(strict=True)
            if not source.is_relative_to(root) or not source.is_file():
                raise ValueError("Fixture artifact escaped its staging root")
            paths[occurrence] = source.relative_to(root).as_posix()
        if set(paths) != {item.occurrence_id for item in manifest.artifacts}:
            raise ValueError("Fixture staged paths do not match manifest artifact occurrences")
        staged.append({"manifest": manifest.to_dict(), "paths": paths})
    envelope = {
        "schema_version": "artifact-v2-fixture-stage-1",
        "cleaner_status": cleaner_status,
        "project_id": project_id,
        "jp_no": jp_no,
        "dept_code": dept_code,
        "registry_selection": selected,
        "records": staged,
    }
    _atomic_json(_staged_records_path(root), envelope)
    return envelope


def _read_staged_records(root):
    root = Path(root).resolve()
    path = _staged_records_path(root)
    if path.is_symlink() or not path.is_file():
        raise ValueError("Missing or unsafe staged Artifact v2 records")
    envelope = json.loads(path.read_text(encoding="utf-8"))
    if envelope.get("schema_version") != "artifact-v2-fixture-stage-1":
        raise ValueError("Unsupported staged Artifact v2 fixture version")
    records = []
    if not isinstance(envelope.get("records"), list) or not envelope["records"]:
        raise ValueError("Staged Artifact v2 fixture has no records")
    for item in envelope["records"]:
        raw_manifest = item.get("manifest", {})
        artifacts = tuple(ArtifactEntry(**value) for value in raw_manifest.get("artifacts", []))
        manifest = RecordManifest(**{**raw_manifest, "artifacts": artifacts})
        raw_paths = item.get("paths", {})
        paths = {}
        for occurrence, relative in raw_paths.items():
            if not isinstance(relative, str) or Path(relative).is_absolute():
                raise ValueError("Invalid staged artifact path")
            source = (root / relative).resolve(strict=True)
            if not source.is_relative_to(root) or not source.is_file():
                raise ValueError("Staged artifact path escaped its fixture root")
            paths[occurrence] = source
        if set(paths) != {entry.occurrence_id for entry in manifest.artifacts}:
            raise ValueError("Staged artifact path set differs from its manifest")
        records.append((manifest, paths))
    return envelope, records


def materialize_source_artifacts(client, bucket, root):
    """Finish local source/structured preparation before any artifact publish."""
    _, clean, cleaner_status = _prepare_csv_fixture(root)
    egp, egp_paths, project_id, jp_no, dept_code = _egp_batch_record(clean)
    _ensure_bucket(client, bucket)
    jp_values, dept_values, selected = _publish_and_select_registry(client, bucket, clean, egp)
    if jp_no not in jp_values or dept_code not in dept_values:
        raise AssertionError("DBD/RSS IDs were not selected through the common registry")
    common_pdf = Path(root) / "shared-fixture.pdf"
    expected_pdf = b"%PDF-1.7\nSYNTHETIC E2E fixture only\n%%EOF\n"
    if common_pdf.exists() and common_pdf.read_bytes() != expected_pdf:
        raise ValueError("Existing fixture PDF differs; refusing overwrite")
    common_pdf.write_bytes(expected_pdf)
    dbd, dbd_paths = _materialize_dbd_fixture(root, jp_no, common_pdf.read_bytes())
    dbd_sqlite, dbd_sqlite_paths = _dbd_sqlite_snapshot(root, dbd, dbd_paths)
    dbd, dbd_paths = from_source_record(dbd, dbd_paths, entity_refs={"jp_no": jp_no})
    rss, rss_paths = _materialize_rss_fixture(root, project_id, dept_code, common_pdf.read_bytes())
    rss, rss_paths = from_source_record(
        rss, rss_paths, entity_refs={"project_id": project_id, "dept_code": dept_code}
    )
    records = [(egp, egp_paths), (dbd, dbd_paths),
               (dbd_sqlite, dbd_sqlite_paths), (rss, rss_paths)]
    envelope = _write_staged_records(
        root, cleaner_status=cleaner_status, project_id=project_id, jp_no=jp_no,
        dept_code=dept_code, selected=selected, records=records,
    )
    print(json.dumps({"step": "materialize", "status": "prepared",
                      "source_records": len(records),
                      "artifact_occurrences": sum(len(m.artifacts) for m, _ in records),
                      "project_id": project_id, "jp_no": jp_no, "dept_code": dept_code,
                      "stage_schema": envelope["schema_version"]}, sort_keys=True))


def publish_artifacts(client, bucket, root, endpoint):
    envelope, records = _read_staged_records(root)
    _ensure_bucket(client, bucket)
    clean_status = envelope["cleaner_status"]
    project_id, jp_no, dept_code = (envelope["project_id"], envelope["jp_no"], envelope["dept_code"])
    selected = envelope["registry_selection"]
    fingerprint = _input_fingerprint(root, selected)
    receipt = root / "local-receipt.json"
    result = publish_batch_resumable(
        client, bucket, records, receipt, target_id=f"silo-lab:{endpoint}/{bucket}",
        input_fingerprint=fingerprint, max_workers=4)
    print(json.dumps({"step": "publish", "cleaner_status": clean_status,
                      "source_records": len(records), "artifact_occurrences": sum(len(m.artifacts) for m, _ in records),
                      "parallel_workers": 4, **result}, ensure_ascii=False, sort_keys=True))


def verify_artifacts(client, bucket, root, endpoint):
    root = Path(root).resolve()
    marker_path = root / "artifact-v2-complete.json"
    if marker_path.is_symlink():
        raise ValueError("Unsafe fixture completion marker symlink")
    marker_path.unlink(missing_ok=True)
    envelope, records = _read_staged_records(root)
    clean_status = envelope["cleaner_status"]
    project_id, jp_no, dept_code = (envelope["project_id"], envelope["jp_no"], envelope["dept_code"])
    selected = envelope["registry_selection"]
    receipt_path = root / "local-receipt.json"
    receipt_bytes = receipt_path.read_bytes()
    receipt = json.loads(receipt_bytes)
    target_id = f"silo-lab:{endpoint}/{bucket}"
    expected_fingerprint = _input_fingerprint(root, selected)
    manifest_hashes = {
        record_key(m.source, m.partition, m.record_id, m.version): hashlib.sha256(
            (json.dumps(m.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        ).hexdigest()
        for m, _ in records
    }
    if (receipt.get("schema_version") != "artifact-v2-batch-receipt-1"
            or receipt.get("status") != "complete" or receipt.get("bucket") != bucket
            or receipt.get("target_id") != target_id
            or receipt.get("input_fingerprint") != expected_fingerprint
            or receipt.get("expected_manifest_keys") != sorted(manifest_hashes)
            or receipt.get("record_count") != len(manifest_hashes)
            or set(receipt.get("verified_records", {})) != set(manifest_hashes)):
        raise ValueError("Missing, incomplete or misrouted fixture receipt")
    for key, digest in manifest_hashes.items():
        proof = receipt["verified_records"].get(key, {})
        if proof.get("verified") is not True or proof.get("manifest_sha256") != digest:
            raise ValueError(f"Receipt proof does not match fixture manifest: {key}")
    expected = {}
    for manifest, contents in records:
        key = record_key(manifest.source, manifest.partition, manifest.record_id, manifest.version)
        remote = json.loads(_read_object(client, bucket, key))
        if remote != manifest.to_dict():
            raise AssertionError(f"Remote manifest differs from local input: {key}")
        for entry in manifest.artifacts:
            source = contents[entry.occurrence_id]
            body = source.read_bytes() if isinstance(source, Path) else source
            if len(body) != entry.size_bytes or hashlib.sha256(body).hexdigest() != entry.sha256:
                raise AssertionError(f"Local fixture does not match manifest: {entry.occurrence_id}")
            expected[entry.blob_key] = body
    for key, body in expected.items():
        if _read_object(client, bucket, key) != body:
            raise AssertionError(f"Remote blob mismatch: {key}")
    manifests = [o.object_name for o in client.list_objects(bucket, prefix="records/", recursive=True)]
    blobs = [o.object_name for o in client.list_objects(bucket, prefix="blobs/", recursive=True)]
    if len(manifests) != len(manifest_hashes) or len(blobs) != len(expected):
        raise AssertionError(f"Unexpected inventory manifests={len(manifests)} blobs={len(blobs)}")
    marker = {
        "schema_version": "artifact-v2-completion-marker-1", "status": "complete",
        "fixture_only": True, "bucket": bucket, "target_id": target_id,
        "input_fingerprint": expected_fingerprint,
        "receipt_sha256": hashlib.sha256(receipt_bytes).hexdigest(),
        "expected_manifest_keys": sorted(manifest_hashes),
        "record_count": len(manifest_hashes), "manifest_count": len(manifests),
        "unique_blob_count": len(blobs),
        "verified_bytes": sum(len(body) for body in expected.values()),
    }
    _atomic_json(marker_path, marker)
    return {"status": "passed", "backend": "SILO", "fixture_only": True,
            "cleaner_status": clean_status, "project_id": project_id, "jp_no": jp_no,
            "dept_code": dept_code, "source_records": len(records),
            "artifact_occurrences": sum(len(m.artifacts) for m, _ in records),
            "unique_blobs": len(blobs), "record_manifests": len(manifests),
            "registry_selections": 2, "verified_bytes": marker["verified_bytes"],
            "completion_marker": str(marker_path)}


def cleanup_fixture(root, bucket, endpoint):
    """Remove only generated fixture inputs after receipt-gated remote verification."""
    root = Path(root).resolve()
    marker_path = root / "artifact-v2-complete.json"
    receipt_path = root / "local-receipt.json"
    if marker_path.is_symlink() or receipt_path.is_symlink():
        raise ValueError("Unsafe fixture completion or receipt symlink")
    if not marker_path.is_file() or not receipt_path.is_file():
        raise ValueError("A complete verification receipt and completion marker are required")
    marker = json.loads(marker_path.read_text(encoding="utf-8"))
    receipt_bytes = receipt_path.read_bytes()
    receipt = json.loads(receipt_bytes)
    target_id = f"silo-lab:{endpoint}/{bucket}"
    if (marker.get("schema_version") != "artifact-v2-completion-marker-1"
            or marker.get("status") != "complete" or marker.get("fixture_only") is not True
            or marker.get("bucket") != bucket or marker.get("target_id") != target_id
            or marker.get("receipt_sha256") != hashlib.sha256(receipt_bytes).hexdigest()
            or receipt.get("status") != "complete" or receipt.get("bucket") != bucket
            or receipt.get("target_id") != target_id
            or marker.get("input_fingerprint") != receipt.get("input_fingerprint")
            or marker.get("record_count") != receipt.get("record_count")):
        raise ValueError("Fixture completion gate does not match the current receipt")
    removed = []
    for name in ("source", "clean", "dbd-source", "dbd-structured", "rss-source-bundles"):
        path = root / name
        if path.is_symlink() or path.parent.resolve() != root or path.resolve(strict=False).parent != root:
            raise ValueError(f"Unsafe fixture cleanup path: {name}")
        if path.exists():
            if not path.is_dir():
                raise ValueError(f"Expected fixture directory: {name}")
            shutil.rmtree(path)
            removed.append(name)
    shared = root / "shared-fixture.pdf"
    if shared.is_symlink() or shared.parent.resolve() != root:
        raise ValueError("Unsafe shared fixture path")
    if shared.exists():
        if not shared.is_file():
            raise ValueError("Expected shared fixture file")
        shared.unlink()
        removed.append(shared.name)
    staged = root / "staged-artifact-v2-records.json"
    if staged.is_symlink():
        raise ValueError("Unsafe staged fixture record index")
    if staged.exists():
        if not staged.is_file():
            raise ValueError("Expected staged fixture record index file")
        staged.unlink()
        removed.append(staged.name)
    result = {"schema_version": "artifact-v2-cleanup-marker-1", "status": "cleaned",
              "fixture_only": True, "bucket": bucket, "target_id": target_id,
              "receipt_sha256": hashlib.sha256(receipt_bytes).hexdigest(),
              "removed_paths": removed}
    _atomic_json(root / "artifact-v2-cleanup-complete.json", result)
    return result


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=("prepare", "registry", "materialize", "publish", "verify", "cleanup", "run"), nargs="?", default="run")
    parser.add_argument("--root")
    args = parser.parse_args()
    root = _root_from_args(args.root)
    endpoint, client, bucket = _connection()
    if args.step == "prepare":
        prepare_fixture(root)
        return
    _ensure_bucket(client, bucket)
    if args.step == "registry":
        publish_registry(client, bucket, root)
        return
    if args.step == "materialize":
        materialize_source_artifacts(client, bucket, root)
        return
    if args.step == "publish":
        publish_artifacts(client, bucket, root, endpoint)
        return
    if args.step == "verify":
        print(json.dumps(verify_artifacts(client, bucket, root, endpoint), ensure_ascii=False, sort_keys=True))
        return
    if args.step == "cleanup":
        print(json.dumps(cleanup_fixture(root, bucket, endpoint), ensure_ascii=False, sort_keys=True))
        return
    prepare_fixture(root)
    publish_registry(client, bucket, root)
    materialize_source_artifacts(client, bucket, root)
    publish_artifacts(client, bucket, root, endpoint)
    summary = verify_artifacts(client, bucket, root, endpoint)
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    print(json.dumps(cleanup_fixture(root, bucket, endpoint), ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
