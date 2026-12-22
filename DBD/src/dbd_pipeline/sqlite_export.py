"""Clean queryable company fields and build one SQLite database per DBD date."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .normalization import profile_hash


TAX_ID_RE = re.compile(r"^[0-9]{13}$")
DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
NUMERIC_RE = re.compile(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)$")
PLACEHOLDER_CODES = {"XX", "XXXX", "XXXXXX"}

PROJECT_ROOT = Path(__file__).resolve().parents[2]

PROFILE_FIELDS = {
    "jp_name_old": "jpNameOld", "business_size_code": "businessSizeCode",
    "address_en": "addressE", "zip_code": "zipCode", "phone_no": "phoneNo", "email": "email",
}
COMMITTEE_FIELDS = {
    "first_name_en": "firstNameE", "last_name_en": "lastNameE", "nationality_code": "ntCode",
    "invest_type": "investType", "jp_type_code": "jpTypeCode",
}
SIGN_FIELDS = {"sign_description_en": "signDescriptionE", "jp_type_code": "jpTypeCode"}
OBSERVATION_FIELDS = ("content_hash", "profile_pdf_rel_path", "profile_pdf_sha256", "files_json")
ENRICHMENT_COLUMNS = {
    "observations": dict.fromkeys(OBSERVATION_FIELDS, "TEXT"),
    "companies": dict.fromkeys(PROFILE_FIELDS, "TEXT"),
    "committees": {**dict.fromkeys(COMMITTEE_FIELDS, "TEXT"), "row_no": "INTEGER", "update_date": "TEXT"},
    "sign_committees": {**dict.fromkeys(SIGN_FIELDS, "TEXT"), "row_no": "INTEGER"},
}

COMPANY_COLUMNS = (
    "jp_name",
    "jp_name_en",
    "status_code",
    "status_desc",
    "type_code",
    "type_desc",
    "registration_date",
    "province_code",
    "province",
    "district_code",
    "district",
    "subdistrict_code",
    "subdistrict",
    "address",
    "capital_amount",
    "paid_amount",
    "total_asset",
    "total_income",
    "total_equity",
    "net_profit",
    "fiscal_year",
    "business_type_code",
    "business_type",
    "setup_objective_code",
    "setup_objective",
    "submitted_objective_code",
    "submitted_objective",
    *PROFILE_FIELDS,
)


SCHEMA = """
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS observations (
    observation_id TEXT PRIMARY KEY,
    retrieval_date TEXT NOT NULL,
    tax_id TEXT NOT NULL,
    checked_at TEXT,
    schema_version TEXT,
    manifest_schema_version TEXT,
    company_sha256 TEXT,
    profile_hash TEXT,
    raw_sha256 TEXT,
    previous_hash TEXT,
    manifest_path TEXT NOT NULL,
    company_path TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS companies (
    observation_id TEXT PRIMARY KEY REFERENCES observations(observation_id) ON DELETE CASCADE,
    tax_id TEXT NOT NULL,
    jp_no TEXT,
    jp_name TEXT,
    jp_name_en TEXT,
    status_code TEXT,
    status_desc TEXT,
    type_code TEXT,
    jp_type_code TEXT,
    profile_hash TEXT,
    type_desc TEXT,
    registration_date TEXT,
    province_code TEXT,
    province TEXT,
    district_code TEXT,
    district TEXT,
    subdistrict_code TEXT,
    subdistrict TEXT,
    address TEXT,
    capital_amount REAL,
    paid_amount REAL,
    total_asset REAL,
    total_income REAL,
    total_equity REAL,
    net_profit REAL,
    fiscal_year TEXT,
    business_type_code TEXT,
    business_type TEXT,
    setup_objective_code TEXT,
    setup_objective TEXT,
    submitted_objective_code TEXT,
    submitted_objective TEXT,
    payload_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS committee_members (
    observation_id TEXT NOT NULL REFERENCES observations(observation_id) ON DELETE CASCADE,
    member_kind TEXT NOT NULL CHECK (member_kind IN ('committee', 'signatory')),
    member_index INTEGER NOT NULL,
    sequence INTEGER,
    full_name TEXT,
    full_name_en TEXT,
    member_json TEXT NOT NULL,
    PRIMARY KEY (observation_id, member_kind, member_index)
);
CREATE TABLE IF NOT EXISTS committees (
    observation_id TEXT NOT NULL REFERENCES observations(observation_id) ON DELETE CASCADE,
    member_index INTEGER NOT NULL,
    cmt_no TEXT,
    title_name TEXT,
    first_name TEXT,
    middle_name TEXT,
    last_name TEXT,
    cmt_type_code TEXT,
    invest_amt REAL,
    cmt_seq INTEGER,
    member_json TEXT NOT NULL,
    PRIMARY KEY (observation_id, member_index)
);
CREATE TABLE IF NOT EXISTS sign_committees (
    observation_id TEXT NOT NULL REFERENCES observations(observation_id) ON DELETE CASCADE,
    member_index INTEGER NOT NULL,
    sign_description TEXT,
    sign_seq INTEGER,
    member_json TEXT NOT NULL,
    PRIMARY KEY (observation_id, member_index)
);
CREATE TABLE IF NOT EXISTS quality_issues (
    issue_id INTEGER PRIMARY KEY,
    retrieval_date TEXT NOT NULL,
    observation_id TEXT,
    tax_id TEXT,
    source_path TEXT NOT NULL,
    issue_code TEXT NOT NULL,
    field_path TEXT,
    severity TEXT NOT NULL,
    details_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_observations_tax_id ON observations(tax_id);
CREATE INDEX IF NOT EXISTS idx_companies_tax_id ON companies(tax_id);
CREATE INDEX IF NOT EXISTS idx_members_name ON committee_members(full_name);
CREATE INDEX IF NOT EXISTS idx_committees_cmt_no ON committees(cmt_no);
CREATE INDEX IF NOT EXISTS idx_sign_committees_seq ON sign_committees(sign_seq);
CREATE INDEX IF NOT EXISTS idx_quality_issues_code ON quality_issues(issue_code);
CREATE INDEX IF NOT EXISTS idx_quality_issues_source ON quality_issues(source_path);
"""


def compact_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def project_relative(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return path.resolve().as_posix()


def valid_date_folder(name: str) -> bool:
    if not DATE_RE.fullmatch(name):
        return False
    try:
        date.fromisoformat(name)
        return True
    except ValueError:
        return False


def clean_text(value: Any, stats: Counter[str]) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        value = str(value)
    normalized = unicodedata.normalize("NFC", value).strip()
    if normalized != value:
        stats["text_values_normalized"] += 1
    if not normalized:
        stats["blank_values_to_null"] += 1
        return None
    return normalized


def to_sql_number(value: Any) -> int | float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        text = str(value)
    else:
        text = str(value).strip()
    if not text:
        return None
    if not isinstance(value, (int, float)) and not NUMERIC_RE.fullmatch(text):
        raise ValueError("not an unambiguous numeric value")
    number = Decimal(text)
    if not number.is_finite():
        raise ValueError("numeric value is not finite")
    if number == number.to_integral_value():
        return int(number)
    return float(number)


def to_iso_date(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, list) and len(value) >= 3:
        year, month, day = (int(value[0]), int(value[1]), int(value[2]))
        if year >= 2400:
            year -= 543
        return date(year, month, day).isoformat()
    if isinstance(value, str):
        normalized = unicodedata.normalize("NFC", value).strip()
        if not normalized:
            return None
        candidate = normalized[:10]
        parsed = date.fromisoformat(candidate)
        if parsed.year >= 2400:
            parsed = date(parsed.year - 543, parsed.month, parsed.day)
        return parsed.isoformat()
    raise ValueError("unrecognized date value")


def promoted_text(value: Any, stats: Counter[str]) -> str | None:
    if not isinstance(value, (str, int)) or isinstance(value, bool):
        return None
    text = clean_text(value, stats)
    return None if text == "-" else text


def promoted_row_no(value: Any) -> int | None:
    if type(value) not in (int, str) or not re.fullmatch(r"[0-9]{1,19}", str(value).strip()):
        return None
    integer = int(value)
    return integer if integer <= 2**63 - 1 else None


def enrichment_coverage(db: sqlite3.Connection) -> dict[str, Any]:
    report = {}
    for table, candidates in ENRICHMENT_COLUMNS.items():
        existing = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        columns = [column for column in candidates if column in existing]
        if columns:
            expressions = ", ".join(f'count("{column}")' for column in columns)
            total, *counts = db.execute(f"SELECT count(*), {expressions} FROM {table}").fetchone()
            report[table] = {column: {"present": count, "not_available": total - count}
                             for column, count in zip(columns, counts)}
    return report


def nested_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def add_issue(
    db: sqlite3.Connection,
    retrieval_date: str,
    source_path: str,
    issue_code: str,
    *,
    observation_id: str | None = None,
    tax_id: str | None = None,
    field_path: str | None = None,
    severity: str = "warning",
    details: Any = None,
) -> None:
    db.execute(
        """INSERT INTO quality_issues
           (retrieval_date, observation_id, tax_id, source_path, issue_code,
            field_path, severity, details_json)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            retrieval_date,
            observation_id,
            tax_id,
            source_path,
            issue_code,
            field_path,
            severity,
            compact_json(details if details is not None else {}),
        ),
    )


def member_names(member: dict[str, Any], stats: Counter[str]) -> tuple[str | None, str | None]:
    title = clean_text(member.get("titleName"), stats)
    first = clean_text(member.get("firstName"), stats)
    middle = clean_text(member.get("middleName"), stats)
    last = clean_text(member.get("lastName"), stats)
    full = " ".join(part for part in (title, first, middle, last) if part) or None

    title_en = clean_text(member.get("titleNameE"), stats)
    first_en = clean_text(member.get("firstNameE"), stats)
    middle_en = clean_text(member.get("middleNameE"), stats)
    last_en = clean_text(member.get("lastNameE"), stats)
    full_en = " ".join(part for part in (title_en, first_en, middle_en, last_en) if part) or None
    return full, full_en


def flatten_company(
    company: dict[str, Any],
    stats: Counter[str],
    issue: Any,
) -> dict[str, Any]:
    status = nested_dict(company.get("jpStatus"))
    legal_type = nested_dict(company.get("jpType"))
    province = nested_dict(company.get("locationProvince"))
    district = nested_dict(company.get("locationAmpur"))
    subdistrict = nested_dict(company.get("locationTumbon"))
    business_type = nested_dict(company.get("businessType"))
    setup_objective = nested_dict(company.get("setupObjType"))
    submitted_objective = nested_dict(company.get("submitObjType"))

    text_fields = {
        "jp_name": company.get("jpName"),
        "jp_name_en": company.get("jpNameE"),
        "status_code": company.get("jpStatCode"),
        "status_desc": status.get("jpStatDesc"),
        "type_code": company.get("jpTypeCode"),
        "type_desc": legal_type.get("jpTypeDesc"),
        "province_code": company.get("pvCode"),
        "province": province.get("pvDesc"),
        "district_code": company.get("ampurCode"),
        "district": district.get("ampurDesc"),
        "subdistrict_code": company.get("tumbonCode"),
        "subdistrict": subdistrict.get("tumbonDesc"),
        "address": company.get("address"),
        "fiscal_year": company.get("fiscalYear"),
        "business_type_code": company.get("businessTypeCode"),
        "business_type": business_type.get("businessTypeDesc"),
        "setup_objective_code": company.get("setupObjCode"),
        "setup_objective": setup_objective.get("objDesc"),
        "submitted_objective_code": company.get("submitObjCode"),
        "submitted_objective": submitted_objective.get("objDesc"),
    }
    values: dict[str, Any] = {
        key: clean_text(value, stats) for key, value in text_fields.items()
    }
    values.update({column: promoted_text(company.get(key), stats) for column, key in PROFILE_FIELDS.items()})

    registration_date = None
    try:
        registration_date = to_iso_date(company.get("regDate"))
    except (TypeError, ValueError, OverflowError) as exc:
        if company.get("regDate") not in (None, "", []):
            issue(
                "invalid_date",
                "company.regDate",
                "warning",
                {"value": company.get("regDate"), "error": str(exc)},
            )
    values["registration_date"] = registration_date

    numeric_fields = {
        "capital_amount": "capAmt",
        "paid_amount": "paidAmt",
        "total_asset": "totalAsset",
        "total_income": "totalIncome",
        "total_equity": "totalEquity",
        "net_profit": "netProfit",
    }
    for column, field in numeric_fields.items():
        raw_value = company.get(field)
        try:
            values[column] = to_sql_number(raw_value)
        except (InvalidOperation, TypeError, ValueError, OverflowError) as exc:
            values[column] = None
            if raw_value not in (None, ""):
                issue(
                    "invalid_numeric",
                    f"company.{field}",
                    "warning",
                    {"value": raw_value, "error": str(exc)},
                )

    for field_path, value in (
        ("company.pvCode", company.get("pvCode")),
        ("company.ampurCode", company.get("ampurCode")),
        ("company.tumbonCode", company.get("tumbonCode")),
    ):
        if isinstance(value, str) and value.strip().upper() in PLACEHOLDER_CODES:
            issue(
                "placeholder_location_code",
                field_path,
                "info",
                {"value": value},
            )
    return values


def load_json_bytes(path: Path) -> tuple[bytes, str, Any]:
    data = path.read_bytes()
    text = data.decode("utf-8-sig")

    def reject_constant(value: str) -> None:
        raise ValueError(f"non-standard JSON number {value}")

    parsed = json.loads(text, parse_constant=reject_constant)
    return data, text, parsed


def discover_date_dirs(input_root: Path, selected_date: str | None) -> list[Path]:
    if selected_date:
        if not valid_date_folder(selected_date):
            raise ValueError(f"Invalid date: {selected_date}; expected YYYY-MM-DD")
        selected = input_root / selected_date
        if not selected.is_dir():
            raise FileNotFoundError(f"Date folder does not exist: {selected}")
        return [selected]
    if not input_root.is_dir():
        raise FileNotFoundError(f"Input root does not exist: {input_root}")
    return sorted(
        (path for path in input_root.iterdir() if path.is_dir() and valid_date_folder(path.name)),
        key=lambda path: path.name,
    )


def iter_tax_and_observation_dirs(date_dir: Path, stats: Counter[str]):
    with os.scandir(date_dir) as tax_entries:
        for tax_entry in tax_entries:
            if not tax_entry.is_dir(follow_symlinks=False):
                continue
            stats["tax_id_folders"] += 1
            tax_path = Path(tax_entry.path)
            found_observation = False
            try:
                with os.scandir(tax_entry.path) as observations:
                    for observation_entry in observations:
                        if observation_entry.is_dir(follow_symlinks=False):
                            found_observation = True
                            yield tax_path, Path(observation_entry.path)
            except OSError as exc:
                stats["malformed_folders"] += 1
                stats["filesystem_errors"] += 1
                yield tax_path, exc
            if not found_observation:
                stats["incomplete_folders"] += 1


def make_database(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA synchronous = NORMAL")
    db.executescript(SCHEMA)
    migrations = {
        **ENRICHMENT_COLUMNS,
        "observations": {"profile_hash": "TEXT", **ENRICHMENT_COLUMNS["observations"]},
        "companies": {"jp_no": "TEXT", "jp_type_code": "TEXT", "profile_hash": "TEXT", **ENRICHMENT_COLUMNS["companies"]},
    }
    for table, columns in migrations.items():
        existing = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        for column, definition in columns.items():
            if column not in existing:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")
    return db


def import_date(
    date_dir: Path,
    output_root: Path,
    observation_paths: list[Path] | None = None,
) -> dict[str, Any]:
    retrieval_date = date_dir.name
    stats: Counter[str] = Counter()
    db_path = output_root / f"{retrieval_date}.sqlite3"
    db = make_database(db_path)
    seen_tax_hashes: dict[str, set[str]] = defaultdict(set)
    seen_tax_ids: dict[str, str] = {}

    try:
        db.execute("BEGIN")
        if observation_paths is None:
            candidates = iter_tax_and_observation_dirs(date_dir, stats)
        else:
            candidates = ((path.parent, path) for path in observation_paths)
        for tax_path, observation_path in candidates:
            if isinstance(observation_path, OSError):
                add_issue(
                    db,
                    retrieval_date,
                    project_relative(tax_path),
                    "filesystem_error",
                    severity="error",
                    details={"error": str(observation_path)},
                )
                continue

            stats["observation_folders"] += 1
            source_path = project_relative(observation_path)
            manifest_path = observation_path / "manifest.json"
            company_path = observation_path / "company.json"
            raw_path = observation_path / "raw.json"
            observation_id = observation_path.name
            folder_tax_id = tax_path.name
            issues: list[tuple[str, str | None, str, Any]] = []

            def queue_issue(code: str, field: str | None, severity: str, details: Any) -> None:
                issues.append((code, field, severity, details))

            def reject(code: str, details: Any, *, tax_id: str | None = None) -> None:
                stats["malformed_folders"] += 1
                stats[f"issue_{code}"] += 1
                add_issue(
                    db,
                    retrieval_date,
                    source_path,
                    code,
                    observation_id=observation_id,
                    tax_id=tax_id or folder_tax_id,
                    severity="error",
                    details=details,
                )

            db.execute("DELETE FROM quality_issues WHERE source_path = ?", (source_path,))

            if not manifest_path.is_file() or not company_path.is_file():
                stats["incomplete_folders"] += 1
                add_issue(
                    db,
                    retrieval_date,
                    source_path,
                    "incomplete_observation",
                    observation_id=observation_id,
                    tax_id=folder_tax_id,
                    severity="warning",
                    details={
                        "manifest_present": manifest_path.is_file(),
                        "company_present": company_path.is_file(),
                    },
                )
                continue

            try:
                _, _, manifest = load_json_bytes(manifest_path)
                if not isinstance(manifest, dict):
                    raise ValueError("manifest root must be an object")
            except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
                reject("invalid_manifest", {"error": str(exc)})
                continue

            try:
                company_bytes, company_text, document = load_json_bytes(company_path)
                if not isinstance(document, dict):
                    raise ValueError("company document root must be an object")
                company = document.get("company")
                if not isinstance(company, dict):
                    raise ValueError("company object is missing")
            except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
                reject("invalid_company_json", {"error": str(exc)})
                continue

            profile_digest = None
            if raw_path.is_file():
                try:
                    _, _, raw_document = load_json_bytes(raw_path)
                    profile_digest = profile_hash(raw_document.get("details", {}).get("profile"))
                except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
                    queue_issue("invalid_profile_for_hash", "details.profile", "warning", {"error": str(exc)})
            else:
                queue_issue("profile_hash_missing", "details.profile", "warning", {})

            manifest_tax_id = manifest.get("tax_id")
            manifest_date = manifest.get("date")
            manifest_observation_id = manifest.get("observation_id")
            company_tax_id = company.get("jpNo")
            tax_id = str(folder_tax_id)
            if not TAX_ID_RE.fullmatch(tax_id):
                reject("invalid_tax_id", {"folder_tax_id": tax_id})
                continue
            if manifest_tax_id != tax_id or company_tax_id != tax_id:
                reject(
                    "tax_id_mismatch",
                    {
                        "folder_tax_id": tax_id,
                        "manifest_tax_id": manifest_tax_id,
                        "company_jpNo": company_tax_id,
                    },
                )
                continue
            if manifest_date != retrieval_date:
                reject(
                    "retrieval_date_mismatch",
                    {"folder_date": retrieval_date, "manifest_date": manifest_date},
                    tax_id=tax_id,
                )
                continue
            if manifest_observation_id != observation_id:
                reject(
                    "observation_id_mismatch",
                    {
                        "folder_observation_id": observation_id,
                        "manifest_observation_id": manifest_observation_id,
                    },
                    tax_id=tax_id,
                )
                continue

            actual_company_hash = hashlib.sha256(company_bytes).hexdigest()
            files = manifest.get("files") if isinstance(manifest.get("files"), dict) else {}
            declared_company_hash = files.get("company.json")
            if declared_company_hash:
                if declared_company_hash != actual_company_hash:
                    reject(
                        "company_hash_mismatch",
                        {
                            "declared_sha256": declared_company_hash,
                            "actual_sha256": actual_company_hash,
                        },
                        tax_id=tax_id,
                    )
                    continue
            else:
                queue_issue(
                    "company_hash_missing",
                    "manifest.files.company.json",
                    "warning",
                    {},
                )

            if document.get("schema_version") != "dbd-company-v1":
                queue_issue(
                    "unexpected_company_schema",
                    "schema_version",
                    "warning",
                    {"value": document.get("schema_version")},
                )

            existing_self = db.execute(
                "SELECT 1 FROM observations WHERE observation_id = ?", (observation_id,)
            ).fetchone()
            previous_observation = seen_tax_ids.get(tax_id)
            previous_hash = None
            if previous_observation is None and existing_self is None:
                previous = db.execute(
                    """SELECT observation_id, company_sha256 FROM observations
                       WHERE tax_id = ? ORDER BY checked_at DESC, observation_id LIMIT 1""",
                    (tax_id,),
                ).fetchone()
                if previous:
                    previous_observation, previous_hash = previous
            if previous_observation:
                exact_seen = actual_company_hash in seen_tax_hashes[tax_id]
                if previous_hash is not None and previous_hash == actual_company_hash:
                    exact_seen = True
                if exact_seen:
                    queue_issue(
                        "exact_duplicate_observation",
                        None,
                        "info",
                        {"other_observation_id": previous_observation},
                    )
                else:
                    queue_issue(
                        "multiple_observations_same_tax_id",
                        None,
                        "warning",
                        {"other_observation_id": previous_observation},
                    )
            seen_tax_ids[tax_id] = observation_id
            seen_tax_hashes[tax_id].add(actual_company_hash)

            def add_clean_issue(
                code: str,
                field_path: str | None,
                severity: str,
                details: Any,
            ) -> None:
                queue_issue(code, field_path, severity, details)

            local_stats: Counter[str] = Counter()
            flattened = flatten_company(company, local_stats, add_clean_issue)
            stats.update(local_stats)

            committees = document.get("committees")
            signatories = document.get("sign_committees")
            if committees is None:
                committees = []
                queue_issue("missing_committee_array", "committees", "warning", {})
            elif not isinstance(committees, list):
                queue_issue(
                    "invalid_committee_array",
                    "committees",
                    "warning",
                    {"type": type(committees).__name__},
                )
                committees = []
            if signatories is None:
                signatories = []
                queue_issue("missing_signatory_array", "sign_committees", "warning", {})
            elif not isinstance(signatories, list):
                queue_issue(
                    "invalid_signatory_array",
                    "sign_committees",
                    "warning",
                    {"type": type(signatories).__name__},
                )
                signatories = []

            raw_hash = files.get("raw.json")
            pdf_hash = files.get("profile.pdf")
            pdf_path = observation_path / "profile.pdf"
            if not (isinstance(pdf_hash, str) and re.fullmatch(r"[0-9a-f]{64}", pdf_hash) and pdf_path.is_file()):
                pdf_hash = None
            db.execute(
                """INSERT INTO observations
                   (observation_id, retrieval_date, tax_id, checked_at,
                    schema_version, manifest_schema_version, company_sha256,
                    profile_hash, raw_sha256, previous_hash, manifest_path, company_path,
                    content_hash, profile_pdf_rel_path, profile_pdf_sha256, files_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(observation_id) DO UPDATE SET
                     retrieval_date=excluded.retrieval_date,
                     tax_id=excluded.tax_id,
                     checked_at=excluded.checked_at,
                     schema_version=excluded.schema_version,
                     manifest_schema_version=excluded.manifest_schema_version,
                     company_sha256=excluded.company_sha256,
                     profile_hash=excluded.profile_hash,
                     raw_sha256=excluded.raw_sha256,
                     previous_hash=excluded.previous_hash,
                     manifest_path=excluded.manifest_path,
                     company_path=excluded.company_path,
                     content_hash=excluded.content_hash,
                     profile_pdf_rel_path=excluded.profile_pdf_rel_path,
                     profile_pdf_sha256=excluded.profile_pdf_sha256,
                     files_json=excluded.files_json""",
                (
                    observation_id,
                    retrieval_date,
                    tax_id,
                    manifest.get("checked_at"),
                    document.get("schema_version"),
                    manifest.get("schema_version"),
                    actual_company_hash,
                    profile_digest,
                    raw_hash,
                    manifest.get("previous_hash"),
                    project_relative(manifest_path),
                    project_relative(company_path),
                    promoted_text(manifest.get("content_hash"), stats),
                    pdf_path.absolute().relative_to(date_dir.parent.absolute()).as_posix() if pdf_hash else None,
                    pdf_hash,
                    compact_json(files) if files else None,
                ),
            )
            db.execute(
                "DELETE FROM committee_members WHERE observation_id = ?", (observation_id,)
            )
            company_values = [flattened.get(column) for column in COMPANY_COLUMNS]
            column_list = ", ".join(COMPANY_COLUMNS)
            update_list = ", ".join(f"{column}=excluded.{column}" for column in COMPANY_COLUMNS)
            db.execute(
                f"""INSERT INTO companies
                    (observation_id, tax_id, jp_no, jp_type_code, profile_hash,
                     {column_list}, payload_json)
                    VALUES ({', '.join('?' for _ in range(len(COMPANY_COLUMNS) + 6))})
                    ON CONFLICT(observation_id) DO UPDATE SET
                    tax_id=excluded.tax_id, jp_no=excluded.jp_no,
                    jp_type_code=excluded.jp_type_code, profile_hash=excluded.profile_hash,
                    {update_list}, payload_json=excluded.payload_json""",
                (observation_id, tax_id, company.get("jpNo"), company.get("jpTypeCode"),
                    profile_digest, *company_values, company_text),
            )

            db.execute("DELETE FROM committees WHERE observation_id = ?", (observation_id,))
            db.execute("DELETE FROM sign_committees WHERE observation_id = ?", (observation_id,))
            for member_index, member in enumerate(committees, start=1):
                if not isinstance(member, dict):
                    continue
                try:
                    invest_amt = to_sql_number(member.get("investAmt"))
                except (InvalidOperation, TypeError, ValueError, OverflowError):
                    invest_amt = None
                try:
                    cmt_seq = int(member.get("cmtSeq")) if member.get("cmtSeq") is not None else member_index
                except (TypeError, ValueError, OverflowError):
                    cmt_seq = member_index
                try:
                    update_date = to_iso_date(member.get("updateDate"))
                except (TypeError, ValueError, OverflowError):
                    update_date = None
                    queue_issue("invalid_date", f"committees[{member_index - 1}].updateDate", "warning", {})
                db.execute(
                    """INSERT INTO committees
                       (observation_id, member_index, cmt_no, title_name, first_name,
                        middle_name, last_name, cmt_type_code, invest_amt, cmt_seq, member_json,
                        first_name_en, last_name_en, nationality_code, invest_type, jp_type_code, row_no, update_date)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (observation_id, member_index,
                     clean_text(member.get("cmtNo"), stats),
                     clean_text(member.get("titleName"), stats),
                     clean_text(member.get("firstName"), stats),
                     clean_text(member.get("middleName"), stats),
                     clean_text(member.get("lastName"), stats),
                     clean_text(member.get("cmtTypeCode"), stats),
                     invest_amt, cmt_seq, compact_json(member),
                     *(promoted_text(member.get(key), stats) for key in COMMITTEE_FIELDS.values()),
                     promoted_row_no(member.get("rowNo")), update_date),
                )
            for member_index, member in enumerate(signatories, start=1):
                if not isinstance(member, dict):
                    continue
                try:
                    sign_seq = int(member.get("signSeq")) if member.get("signSeq") is not None else member_index
                except (TypeError, ValueError, OverflowError):
                    sign_seq = member_index
                db.execute(
                    """INSERT INTO sign_committees
                       (observation_id, member_index, sign_description, sign_seq, member_json,
                        sign_description_en, jp_type_code, row_no)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (observation_id, member_index,
                     clean_text(member.get("signDescription"), stats),
                     sign_seq, compact_json(member),
                     *(promoted_text(member.get(key), stats) for key in SIGN_FIELDS.values()),
                     promoted_row_no(member.get("rowNo"))),
                )

            for kind, members in (("committee", committees), ("signatory", signatories)):
                for member_index, member in enumerate(members, start=1):
                    if not isinstance(member, dict):
                        queue_issue(
                            "invalid_member_item",
                            f"{kind}[{member_index - 1}]",
                            "warning",
                            {"type": type(member).__name__},
                        )
                        member = {"value": member}
                    member_local_stats: Counter[str] = Counter()
                    name, name_en = member_names(member, member_local_stats)
                    stats.update(member_local_stats)
                    sequence_value = member.get("cmtSeq", member.get("sequence"))
                    try:
                        sequence = int(sequence_value) if sequence_value is not None else member_index
                    except (TypeError, ValueError, OverflowError):
                        sequence = member_index
                        queue_issue(
                            "invalid_member_sequence",
                            f"{kind}[{member_index - 1}].sequence",
                            "warning",
                            {"value": sequence_value},
                        )
                    db.execute(
                        """INSERT INTO committee_members
                           (observation_id, member_kind, member_index, sequence,
                            full_name, full_name_en, member_json)
                           VALUES (?, ?, ?, ?, ?, ?, ?)""",
                        (
                            observation_id,
                            kind,
                            member_index,
                            sequence,
                            name,
                            name_en,
                            compact_json(member),
                        ),
                    )
                    stats["member_rows"] += 1

            for code, field_path, severity, details in issues:
                add_issue(
                    db,
                    retrieval_date,
                    source_path,
                    code,
                    observation_id=observation_id,
                    tax_id=tax_id,
                    field_path=field_path,
                    severity=severity,
                    details=details,
                )
                stats["quality_issues"] += 1
                stats[f"issue_{code}"] += 1
            stats["imported_observations"] += 1

        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

    return {
        "date": retrieval_date,
        "database": project_relative(db_path),
        **dict(sorted(stats.items())),
    }


def resolve_from_project(path: Path) -> Path:
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


def import_observations(
    input_root: Path,
    output_root: Path,
    retrieval_date: str,
    observation_paths: list[Path],
) -> dict[str, Any]:
    if not observation_paths:
        return {"date": retrieval_date, "imported_observations": 0}
    return import_date(
        Path(input_root) / retrieval_date,
        Path(output_root),
        observation_paths=[Path(path) for path in observation_paths],
    )


def import_dates(input_root: Path, output_root: Path, selected_date: str | None = None):
    date_dirs = discover_date_dirs(Path(input_root), selected_date)
    return [import_date(date_dir, Path(output_root)) for date_dir in date_dirs]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-root", type=Path, default=Path("data/output"))
    parser.add_argument("--output-root", type=Path, default=Path("data/structured"))
    parser.add_argument("--date", help="Process only one YYYY-MM-DD date folder")
    args = parser.parse_args()

    input_root = resolve_from_project(args.input_root)
    output_root = resolve_from_project(args.output_root)
    try:
        summaries = import_dates(input_root, output_root, args.date)
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(summaries, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
