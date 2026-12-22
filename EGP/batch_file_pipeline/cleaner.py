"""Prepare a local monthly e-GP Data Gateway batch; no network side effects."""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack
import csv
from datetime import date
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory


SOURCES = {
    "contracts": ("ข้อมูลโครงการที่ทำสัญญา",
        "เลขที่โครงการ|ชื่อโครงการ|ประเภทหน่วยงานภาครัฐ|รหัสหน่วยงาน|ชื่อหน่วยงาน|รหัสหน่วยงานย่อย|ชื่อหน่วยงานย่อย|ตำบลของหน่วยงานย่อย|อำเภอของหน่วยงานย่อย|จังหวัดของหน่วยงานย่อย|วันที่ประกาศจัดซื้อจัดจ้าง|วงเงินงบประมาณ|ราคากลาง|วิธีการจัดซื้อจัดจ้าง|ประเภทการจัดซื้อจัดจ้าง|เลขประจำตัวผู้เสียภาษีอากรคู่สัญญา|ชื่อคู่สัญญา|มูลค่าสัญญา|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ|วันที่ลงนามในสัญญา|วันที่เริ่มต้น_สิ้นสุดสัญญา|ประเภทคู่สัญญา",
        "project_id project_name agency_type dept_code department_name sub_dept_code sub_department_name subdistrict district province announcement_date budget_amount reference_price procurement_method procurement_type contractor_tax_id contractor_name contract_amount contract_control_id contract_number signing_date contract_period contractor_type"),
    "bidders": ("ข้อมูลผู้เสนอราคาของโครงการที่ทำสัญญา",
        "เลขที่โครงการ|ลำดับที่|รายการพิจารณา|เลขประจำตัวผู้เสียภาษีผู้เสนอราคา|ชื่อผู้เสนอราคา|ราคาที่เสนอ|ประเภทผู้ค้า",
        "project_id bidder_sequence evaluation_item bidder_tax_id bidder_name bid_amount bidder_type"),
    "coordinates": ("ข้อมูลละติจูดลองติจูดโครงการก่อสร้าง",
        "เลขที่โครงการ|ประเภทพิกัด|ลำดับ|ละติจูด|ลองติจูด",
        "project_id coordinate_type coordinate_sequence latitude longitude"),
    "completed_contracts": ("ข้อมูลโครงการที่เสร็จสิ้นเรียบร้อยแล้ว",
        "เลขที่โครงการ|เลขคุมสัญญาบน_EGP|เลขที่สัญญาหรือใบสั่งซื้อ",
        "project_id contract_control_id contract_number"),
}
PROJECT = SOURCES["contracts"][2].split()[:15]
CONTRACT = ["project_id", "contract_control_id", "contract_number", "contractor_tax_id",
            "contractor_name", "contractor_type", "contract_amount", "signing_date",
            "contract_start_date", "contract_end_date"]
PROVENANCE = ["batch_month", "source_file", "source_row"]
TABLES = {
    "projects": PROJECT,
    "contracts": CONTRACT,
    "bidders": SOURCES["bidders"][2].split(),
    "coordinates": SOURCES["coordinates"][2].split(),
    "completed_contracts": SOURCES["completed_contracts"][2].split(),
    "jp_no": ["jp_no"],
    "dept_code": ["dept_code"],
    "quality_issues": ["project_id", "field", "issue"],
}
ID_LISTS = {"jp_no", "dept_code"}
SCHEMA = "egp-batch-clean-v1"
PROJECT_ID = re.compile(r"[0-9]{11}")
TAX_ID = re.compile(r"[0-9]{13}")
CODE = re.compile(r"[0-9]+")
DEPT_CODE = re.compile(r"[A-Za-z]?[0-9]+")
NUMBER = re.compile(r"-?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?")
DATE = re.compile(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})")
NULL_VALUES = {"", "-", "null", "n/a"}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def batch_month(batch: str) -> str:
    if not re.fullmatch(r"(?:25|26)[0-9]{2}(?:0[1-9]|1[0-2])", batch):
        raise ValueError("--batch must be a Buddhist-era YYYYMM, e.g. 256910")
    return f"{int(batch[:4]) - 543:04d}-{batch[4:]}"


def source_metadata(paths: dict[str, Path]) -> dict:
    return {name: {"filename": path.name, "size_bytes": path.stat().st_size,
                   "sha256": digest(path)} for name, path in paths.items()}


def source_rows(path: Path, name: str):
    _, columns, fields = SOURCES[name]
    expected = columns.split("|")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, delimiter="|", strict=True)
        actual = [col.strip() for col in next(reader, [])]
        if len(actual) != len(expected) or set(actual) != set(expected):
            raise ValueError(f"{name}: header mismatch: {path.name}")
        ordered = [actual.index(col) for col in expected]
        for record_no, row in enumerate(reader, 2):
            data = None
            if len(row) == len(expected):
                data = {key: row[idx].strip() for key, idx in zip(fields.split(), ordered)}
            yield record_no, data


def parse_date(value: str) -> str:
    if (match := DATE.fullmatch(value)) is None:
        raise ValueError("invalid date format")
    day, month, year = map(int, match.groups())
    if 2500 <= year <= 2600:
        year -= 543
    if not 1957 <= year <= 2057:
        raise ValueError("year outside supported calendar range")
    return date(year, month, day).isoformat()


class Cleaner:
    def __init__(self, month: str, writers: dict):
        self.month = month
        self.writers = writers
        self.projects = {}
        self.contracts = set()
        self.bidders = set()
        self.coordinates = set()
        self.completed = set()
        self.jp_no = set()
        self.dept_code = set()
        self.inputs = Counter()
        self.outputs = Counter()
        self.issues = Counter()
        self.skipped = Counter()
        self.swapped = 0
        self.as_labeled = 0

    def emit(self, name, row, provenance=None):
        columns = TABLES[name]
        self.writers[name].writerow([row.get(key, "") for key in columns] +
                                    (list(provenance) if provenance else []))
        self.outputs[name] += 1

    def issue(self, field, issue):
        self.issues[issue] += 1
        self.emit("quality_issues", {"project_id": self.project_id, "field": field,
                                     "issue": issue}, self.provenance)

    def date_field(self, value, field):
        if value.casefold() in NULL_VALUES:
            return ""
        try:
            return parse_date(value)
        except ValueError:
            self.issue(field, "invalid_date")
            return ""

    def money_field(self, row, field):
        value = row[field]
        if value.casefold() in NULL_VALUES:
            row[field] = ""
        elif not NUMBER.fullmatch(value):
            row[field] = ""
            self.issue(field, "invalid_amount")
        else:
            row[field] = value.replace(",", "")
            if row[field].startswith("-"):
                self.issue(field, "negative_amount")

    def collect_company(self, row, id_field, type_field):
        if row[type_field] == "นิติบุคคล":
            if TAX_ID.fullmatch(row[id_field]):
                self.jp_no.add(row[id_field])
            else:
                self.issue(id_field, "invalid_company_id")

    def clean_contract(self, row):
        for field in ("announcement_date", "signing_date"):
            row[field] = self.date_field(row[field], field)
        for field in ("budget_amount", "reference_price", "contract_amount"):
            self.money_field(row, field)
        period = row["contract_period"]
        if period.casefold() in NULL_VALUES:
            self.issue("contract_period", "missing_contract_period")
        else:
            parts = period.split("-")
            if len(parts) != 2:
                self.issue("contract_period", "invalid_date")
            else:
                start = self.date_field(parts[0].strip(), "contract_start_date")
                end = self.date_field(parts[1].strip(), "contract_end_date")
                if start and end and end < start:
                    self.issue("contract_period", "end_before_start")
                else:
                    row.update(contract_start_date=start, contract_end_date=end)
        dept_code = row["dept_code"]
        if DEPT_CODE.fullmatch(dept_code):
            self.dept_code.add(dept_code)
        else:
            self.issue("dept_code", "invalid_dept_code")
        self.collect_company(row, "contractor_tax_id", "contractor_type")
        project = tuple(row[key] for key in PROJECT)
        # The full source row remains identifiable even if a project projection conflicts.
        project_hash = hashlib.sha256(repr(project).encode("utf-8")).digest()
        previous = self.projects.get(self.project_id)
        if previous is None:
            self.projects[self.project_id] = project_hash
            self.emit("projects", row, self.provenance)
        elif previous != project_hash:
            self.issue("project_id", "conflicting_project_fields")
        self.check_contract_key(row, self.contracts)

    def check_contract_key(self, row, keys):
        control = row["contract_control_id"]
        if not CODE.fullmatch(control):
            self.issue("contract_control_id", "invalid_contract_control_id")
            return
        key = (self.project_id, control)
        if key in keys:
            self.issue("contract_control_id", "repeated_contract_key")
        keys.add(key)

    def clean_coordinates(self, row):
        values = (row["latitude"], row["longitude"])
        if all(NUMBER.fullmatch(value) and "," not in value for value in values):
            x, y = map(Decimal, values)
            if 5 <= x <= 21 and 97 <= y <= 106:
                self.as_labeled += 1
                return
            if 97 <= x <= 106 and 5 <= y <= 21:
                row["latitude"], row["longitude"] = values[::-1]
                self.swapped += 1
                return
        row.update(latitude="", longitude="")
        self.issue("latitude,longitude", "invalid_coordinate_pair")

    def process(self, name, path):
        for source_row, row in source_rows(path, name):
            self.provenance = (self.month, path.name, source_row)
            self.project_id = row["project_id"] if row else ""
            self.inputs[name] += 1
            if row is None or not PROJECT_ID.fullmatch(self.project_id):
                self.skipped[name] += 1
                self.issue("row" if row is None else "project_id",
                           "wrong_column_count" if row is None else "invalid_project_id")
                continue
            for field in ("contract_number", "contractor_name", "bidder_name"):
                if field in row and row[field].casefold() in NULL_VALUES:
                    row[field] = ""
            if name == "contracts":
                self.clean_contract(row)
            else:
                if self.project_id not in self.projects:
                    self.issue("project_id", "project_not_in_batch")
                if name == "bidders":
                    self.money_field(row, "bid_amount")
                    self.collect_company(row, "bidder_tax_id", "bidder_type")
                    key = (self.project_id, row["bidder_sequence"], row["bidder_tax_id"])
                    if key in self.bidders:
                        self.issue("bidder_sequence", "repeated_bidder_candidate_key")
                    self.bidders.add(key)
                elif name == "coordinates":
                    self.clean_coordinates(row)
                    key = (self.project_id, row["coordinate_type"], row["coordinate_sequence"])
                    if key in self.coordinates:
                        self.issue("coordinate_sequence", "repeated_coordinate_key")
                    self.coordinates.add(key)
                else:
                    self.check_contract_key(row, self.completed)
                    if (self.project_id, row["contract_control_id"]) not in self.contracts:
                        self.issue("contract_control_id", "contract_not_in_batch")
            self.emit(name, row, self.provenance)


def prepare_batch(input_dir: Path, output_dir: Path, batch: str) -> tuple[Path, str]:
    month = batch_month(batch)
    paths = {name: input_dir / f"{prefix}_{batch}.csv"
             for name, (prefix, _, _) in SOURCES.items()}
    for name, path in paths.items():
        if not path.is_file():
            raise ValueError(f"{name}: missing input {path}")
    inputs = source_metadata(paths)
    provenance = {}
    receipt = input_dir / "download-manifest.json"
    if receipt.is_file():
        upstream = json.loads(receipt.read_text(encoding="utf-8"))
        if "revision" in upstream:
            revision = upstream["revision"]
            dates = upstream.get("catalog_dates", {})
            identity = {"source_batch": batch, "catalog_dates": dates, "inputs": inputs}
            expected_revision = hashlib.sha256(json.dumps(
                identity, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
            if (not isinstance(revision, str) or revision != expected_revision
                    or upstream.get("source_batch") != batch or upstream.get("inputs") != inputs
                    or set(dates) != set(SOURCES)):
                raise ValueError("Catalog revision receipt does not match raw inputs")
            provenance = {"catalog_revision": revision, "catalog_dates": dates}
    final = output_dir / month
    if final.exists():
        current = json.loads((final / "manifest.json").read_text(encoding="utf-8"))
        files = current.get("output_files", {})
        if (current.get("schema") != SCHEMA or current.get("batch_month") != month
                or current.get("inputs") != inputs
                or any(current.get(k) != v for k, v in provenance.items())
                or set(files) != {f"{name}.csv" for name in TABLES}
                or any(not (final / filename).is_file()
                       or digest(final / filename) != metadata["sha256"]
                       for filename, metadata in files.items())):
            raise ValueError(f"Existing output differs; refusing to overwrite {final}")
        return final, "already_complete"

    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".egp-batch-", dir=output_dir) as tmp:
        stage = Path(tmp) / month
        stage.mkdir()
        with ExitStack() as stack:
            writers = {}
            for name, fields in TABLES.items():
                stream = stack.enter_context((stage / f"{name}.csv").open(
                    "w", encoding="utf-8", newline=""))
                writers[name] = csv.writer(stream)
                writers[name].writerow(fields + ([] if name in ID_LISTS else PROVENANCE))
            cleaner = Cleaner(month, writers)
            for name, path in paths.items():
                cleaner.process(name, path)
            for name in sorted(ID_LISTS):
                for value in sorted(getattr(cleaner, name)):
                    cleaner.emit(name, {name: value})

        if source_metadata(paths) != inputs:
            raise ValueError("Input changed while the batch was processing")
        manifest = {
            "schema": SCHEMA, "batch_month": month, "source_batch": batch,
            **provenance,
            "inputs": inputs,
            "input_rows": {name: cleaner.inputs[name] for name in SOURCES},
            "skipped_rows": {name: cleaner.skipped[name] for name in SOURCES},
            "quality_issues": dict(cleaner.issues),
            "coordinate_rows_swapped": cleaner.swapped,
            "coordinate_rows_as_labeled": cleaner.as_labeled,
            "dept_code_rss_validation": "not_verified",
            "output_files": {
                f"{name}.csv": {"rows": cleaner.outputs[name],
                                "sha256": digest(stage / f"{name}.csv")}
                for name in TABLES
            },
        }
        (stage / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8")
        if final.exists():
            raise ValueError(f"Output appeared during processing; refusing to overwrite {final}")
        stage.rename(final)
    return final, "completed"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--batch", required=True, help="Source Buddhist-era YYYYMM")
    args = parser.parse_args(argv)
    try:
        path, status = prepare_batch(args.input_dir, args.output_dir, args.batch)
    except (OSError, ValueError, csv.Error, KeyError, TypeError) as exc:
        print(f"e-GP batch: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"status": status, "output": str(path)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
