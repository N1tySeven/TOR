#!/usr/bin/env python3
"""Search DBD DataWarehouse+ by Thai tax/company registration number."""

from __future__ import annotations

import argparse
import base64
from datetime import datetime
import gzip
import html
import json
import re
import sys
from pathlib import Path
from typing import Any

import requests
import time
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


BASE_URL = "https://datawarehouse.dbd.go.th"
REFRESH_PATH = "/api/refresh"
SEARCH_PATH = "/api/v1/company-profiles/infos"
PROFILE_PATH_TEMPLATE = "/api/v1/company-profiles/info/{jp_type_code}/{jp_no}"
COMMITTEES_PATH_TEMPLATE = "/api/v1/company-profiles/committees/{jp_type_code}/{jp_no}"
SIGN_COMMITTEES_PATH_TEMPLATE = "/api/v1/company-profiles/committee-signs/{jp_type_code}/{jp_no}"
DEFAULT_TIMEOUT = 30


class ProfileNotFoundError(requests.HTTPError):
    """The profile endpoint returned 404; distinct from an unmatched search."""


def configure_output_encoding(stream: Any) -> None:
    """Keep Thai CLI output readable on Windows consoles using cp1252."""
    if hasattr(stream, "reconfigure") and getattr(stream, "encoding", "").lower() != "utf-8":
        stream.reconfigure(encoding="utf-8", errors="replace")


def _b64url_decode(value: str) -> bytes:
    value += "=" * (-len(value) % 4)
    return base64.urlsafe_b64decode(value)


def _jwt_payload(token: str) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("ได้รับ idToken ที่ไม่ใช่ JWT")
    return json.loads(_b64url_decode(parts[1]))


def normalize_tax_id(value: str) -> str:
    tax_id = re.sub(r"[\s-]", "", value)
    if not re.fullmatch(r"\d{13}", tax_id):
        raise ValueError("เลขผู้เสียภาษี/เลขทะเบียนต้องเป็นตัวเลข 13 หลัก")
    return tax_id


def build_search_payload(
    tax_id: str,
    *,
    current_page: int = 1,
    sort_by: str = "jpName",
    search_type: str = "",
) -> dict[str, Any]:
    return {
        "keyword": normalize_tax_id(tax_id),
        "type": search_type,
        "sortBy": sort_by,
        "currentPage": current_page,
    }


def decrypt_envelope(envelope: dict[str, Any], token: str, path: str = SEARCH_PATH) -> Any:
    claims = _jwt_payload(token)
    if not claims.get("encKey"):
        raise ValueError("idToken ไม่มี encKey claim สำหรับถอดรหัส")

    info = f"bdw|v{envelope['kid']}|{path}".encode("utf-8")
    key = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=_b64url_decode(envelope["salt"]),
        info=info,
    ).derive(_b64url_decode(claims["encKey"]))
    compressed = AESGCM(key).decrypt(
        _b64url_decode(envelope["iv"]),
        _b64url_decode(envelope["ct"]),
        info,
    )
    return json.loads(gzip.decompress(compressed))


def _session() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "Mozilla/5.0 (compatible; DBDSearchPOC/1.0)",
            "Origin": BASE_URL,
            "Referer": BASE_URL + "/",
        }
    )
    return session


def _timed_request(operation: str, method: str, send):
    start = time.monotonic()
    status = None
    error_type = None
    try:
        response = send()
        status = response.status_code
        response.raise_for_status()
        return response
    except Exception as exc:
        error_type = type(exc).__name__
        raise
    finally:
        event = {"event": "dbd_http_timing", "operation": operation,
                 "method": method, "elapsed_ms": round((time.monotonic() - start) * 1000, 2),
                 "status": status, "error_type": error_type}
        print(json.dumps(event), file=sys.stderr, flush=True)


def _get_id_token(client: requests.Session, timeout: int) -> str:
    refresh = _timed_request("refresh", "POST", lambda: client.post(
        BASE_URL + REFRESH_PATH,
        headers={"Accept": "application/json"},
        timeout=timeout,
    ))
    token = refresh.json().get("idToken")
    if not token:
        raise RuntimeError("ระบบไม่ส่ง idToken กลับมา")
    return token


def _request_api_json(
    client: requests.Session,
    token: str,
    path: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    timeout: int,
) -> Any:
    if path == SEARCH_PATH:
        operation = "search"
    elif path.startswith("/api/v1/company-profiles/info/"):
        operation = "profile"
    elif path.startswith("/api/v1/company-profiles/committees/"):
        operation = "committees"
    elif path.startswith("/api/v1/company-profiles/committee-signs/"):
        operation = "committee_signs"
    else:
        operation = "other"
    try:
        response = _timed_request(operation, method, lambda: client.request(
            method,
            BASE_URL + path,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            },
            json=payload,
            timeout=timeout,
        ))
    except requests.HTTPError as exc:
        if operation == "profile" and getattr(exc.response, "status_code", None) == 404:
            raise ProfileNotFoundError("Profile endpoint returned 404", response=exc.response) from exc
        raise
    if response.headers.get("x-encrypted", "").lower() == "true":
        return decrypt_envelope(response.json(), token, path)
    return response.json()


def search_company(
    tax_id: str,
    *,
    session: requests.Session | None = None,
    timeout: int = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    tax_id = normalize_tax_id(tax_id)
    client = session or _session()
    token = _get_id_token(client, timeout)
    return _request_api_json(
        client,
        token,
        SEARCH_PATH,
        method="POST",
        payload=build_search_payload(tax_id),
        timeout=timeout,
    )


def fetch_company_details(
    tax_id: str,
    *,
    jp_type_code: str = "5",
    session: requests.Session | None = None,
    timeout: int = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    """Fetch the extra profile data used by the DBD print view."""
    tax_id = normalize_tax_id(tax_id)
    client = session or _session()
    token = _get_id_token(client, timeout)
    path_args = {"jp_type_code": jp_type_code, "jp_no": tax_id}
    return {
        "profile": _request_api_json(
            client,
            token,
            PROFILE_PATH_TEMPLATE.format(**path_args),
            timeout=timeout,
        ),
        "committees": _request_api_json(
            client,
            token,
            COMMITTEES_PATH_TEMPLATE.format(**path_args),
            timeout=timeout,
        ),
        "sign_committees": _request_api_json(
            client,
            token,
            SIGN_COMMITTEES_PATH_TEMPLATE.format(**path_args),
            timeout=timeout,
        ),
    }


def is_profile_not_found(error: BaseException) -> bool:
    response = getattr(error, "response", None)
    return isinstance(error, requests.HTTPError) and response is not None and response.status_code == 404


def _first_company(data: dict[str, Any]) -> dict[str, Any] | None:
    rows = data.get("contents") or []
    return rows[0] if rows else None


def _format_thai_date(value: Any) -> str:
    if isinstance(value, (list, tuple)) and len(value) >= 3:
        year, month, day = (int(value[0]), int(value[1]), int(value[2]))
    else:
        match = re.match(r"^(\d{4})[-/](\d{1,2})[-/](\d{1,2})", str(value or ""))
        if not match:
            return "-"
        year, month, day = map(int, match.groups())
    if year < 2400:
        year += 543
    return f"{day:02d}/{month:02d}/{year:04d}"


def _format_money(value: Any) -> str:
    if value in (None, ""):
        return "-"
    try:
        return f"{float(str(value).replace(',', '')):,.2f}"
    except (TypeError, ValueError):
        return str(value)


def _join_address(company: dict[str, Any]) -> str:
    address = str(company.get("address") or "-").strip()
    tumbon = (company.get("locationTumbon") or {}).get("tumbonDesc")
    ampur = (company.get("locationAmpur") or {}).get("ampurDesc")
    province = (company.get("locationProvince") or {}).get("pvDesc")
    parts = [re.sub(r"\s+", " ", address)]
    parts.extend(f"{prefix}{value}" for prefix, value in (("ต.", tumbon), ("อ.", ampur), ("จ.", province)) if value)
    return " ".join(parts)


def _objective_label(company: dict[str, Any], prefix: str) -> str:
    code = company.get(f"{prefix}ObjCode") or ""
    obj_type = company.get(f"{prefix}ObjType") or {}
    description = obj_type.get("objDesc") or ""
    if code or description:
        return f"{code} : {description}".strip(" :")
    return "-"


def _committee_names(details: dict[str, Any]) -> str:
    names = []
    for index, person in enumerate(details.get("committees") or [], start=1):
        title = str(person.get("titleName") or "")
        given = " ".join(
            str(person.get(key) or "").strip()
            for key in ("firstName", "middleName", "lastName")
            if person.get(key)
        )
        name = f"{title}{given}".strip()
        if name:
            names.append(f"{index}.{name}")
    return " ".join(names) or "-"


def _sign_committee_names(details: dict[str, Any]) -> str:
    descriptions = [
        str(item.get("signDescription") or "").strip()
        for item in details.get("sign_committees") or []
        if item.get("signDescription")
    ]
    return " ".join(descriptions) or "-"


def build_print_fields(data: dict[str, Any]) -> list[tuple[str, str]]:
    """Build the fields shown by the DBD print-information page."""
    search_company = _first_company(data) or {}
    details = data.get("details") or {}
    profile = details.get("profile") or {}
    company = {**search_company, **profile}
    jp_type = company.get("jpType") or {}
    jp_status = company.get("jpStatus") or {}
    setup_type = company.get("setupObjType") or {}
    submit_type = company.get("submitObjType") or {}

    return [
        ("เลขทะเบียนนิติบุคคล", str(company.get("jpNo") or "-")),
        ("ประเภทนิติบุคคล", str(jp_type.get("jpTypeDesc") or "-")),
        ("วันที่จดทะเบียนจัดตั้ง", _format_thai_date(company.get("regDate"))),
        ("สถานะนิติบุคคล", str(jp_status.get("jpStatDesc") or "-")),
        ("ทุนจดทะเบียน (บาท)", _format_money(company.get("capAmt"))),
        ("ที่ตั้ง", _join_address(company)),
        ("หมวดธุรกิจตอนจดทะเบียน", _objective_label(company, "setup")),
        ("วัตถุประสงค์ตอนจดทะเบียน", str(company.get("setupObjNameKeyin") or setup_type.get("objDesc") or "-")),
        ("หมวดธุรกิจ (มาจากงบการเงินปีล่าสุด)", _objective_label(company, "submit")),
        ("วัตถุประสงค์ (มาจากงบการเงินปีล่าสุด)", str(company.get("submitObjNameKeyin") or submit_type.get("objDesc") or "-")),
        ("ปีที่ส่งงบการเงิน", str(company.get("submitFinYear") or company.get("fiscalYear") or "-")),
        ("กรรมการ", _committee_names(details)),
        ("คณะกรรมการลงชื่อผูกพัน", _sign_committee_names(details)),
    ]


def render_printable_html(data: dict[str, Any]) -> str:
    company = _first_company(data) or {}

    def esc(value: Any) -> str:
        return html.escape("-" if value in (None, "") else str(value))

    fields = build_print_fields(data)
    rows = "\n".join(
        f"<tr><th>{esc(label)}</th><td>{esc(value)}</td></tr>"
        for label, value in fields
    )
    title = esc(company.get("jpName") or "DBD Company")
    now = datetime.now()
    printed_at = now.strftime("%d/%m/%Y") + " เวลา " + now.strftime("%H:%M:%S")
    return f"""<!doctype html>
<html lang="th">
<head>
  <meta charset="utf-8">
  <title>{title}</title>
  <style>
    @page {{ size: A4; margin: 12mm; }}
    body {{ font-family: Arial, sans-serif; max-width: 900px; margin: 32px auto; color: #111; }}
    header {{ text-align: center; margin-bottom: 18px; }}
    h1 {{ font-size: 23px; margin: 0 0 8px; }}
    h2 {{ font-size: 20px; margin: 0 0 8px; }}
    .printed-at {{ text-align: right; font-size: 13px; margin-bottom: 18px; }}
    table {{ width: 100%; border-collapse: collapse; table-layout: fixed; }}
    th, td {{ border: 1px solid #222; padding: 9px 10px; text-align: left; vertical-align: top; font-size: 14px; }}
    th {{ width: 27%; text-align: right; font-weight: bold; }}
    .notes {{ margin-top: 28px; font-size: 13px; line-height: 1.55; }}
    .actions {{ margin: 20px 0; }}
    button {{ padding: 10px 18px; cursor: pointer; }}
    @media print {{ .actions {{ display: none; }} body {{ margin: 0; }} }}
  </style>
</head>
<body>
  <div class="actions"><button onclick="window.print()">พิมพ์ข้อมูล</button></div>
  <header><h1>ข้อมูล</h1><h2>{title}</h2></header>
  <div class="printed-at">วันที่สั่งพิมพ์ : {printed_at}</div>
  <table>{rows}</table>
  <section class="notes">
    <p>ข้อควรทราบ</p>
    <p>1. ข้อมูลตามที่ปรากฏอาจมีการเปลี่ยนแปลง หากนิติบุคคลนั้นทำการจดทะเบียนแก้ไขเปลี่ยนแปลง หลังจากวันและเวลาที่ได้พิมพ์เอกสารนี้</p>
    <p>2. ข้อมูลนี้เป็นข้อมูลจากระบบ DBD DataWarehouse+ โปรดตรวจสอบข้อมูลก่อนนำไปใช้ประโยชน์</p>
  </section>
</body>
</html>
"""


def _print_summary(data: dict[str, Any]) -> None:
    company = _first_company(data)
    if not company:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return
    jp_type = company.get("jpType") or {}
    jp_status = company.get("jpStatus") or {}
    province = company.get("locationProvince") or {}
    print(f"เลขทะเบียน: {company.get('jpNo', '-')}")
    print(f"ชื่อ: {company.get('jpName', '-')}")
    print(f"ประเภท: {jp_type.get('jpTypeDesc', '-')}")
    print(f"สถานะ: {jp_status.get('jpStatDesc', '-')}")
    print(f"จังหวัด: {province.get('pvDesc', '-')}")
    print(f"จำนวนผลลัพธ์: {(data.get('meta') or {}).get('totalItems', 0)}")


def main(argv: list[str] | None = None) -> int:
    configure_output_encoding(sys.stdout)
    configure_output_encoding(sys.stderr)
    parser = argparse.ArgumentParser(description="ค้นหาข้อมูล DBD ด้วยเลข 13 หลัก")
    parser.add_argument("tax_id", help="เลขผู้เสียภาษี/เลขทะเบียน 13 หลัก")
    parser.add_argument(
        "--html",
        metavar="FILE",
        help="สร้างไฟล์ HTML สำหรับเปิดใน Chrome และกดพิมพ์",
    )
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    args = parser.parse_args(argv)

    try:
        data = search_company(args.tax_id, timeout=args.timeout)
    except (requests.RequestException, ValueError, RuntimeError, KeyError) as exc:
        print(f"เกิดข้อผิดพลาด: {exc}", file=sys.stderr)
        return 1

    _print_summary(data)
    if args.html:
        printable_data = data
        company = _first_company(data)
        if company:
            try:
                details = fetch_company_details(
                    args.tax_id,
                    jp_type_code=str(company.get("jpTypeCode") or "5"),
                    timeout=args.timeout,
                )
            except requests.HTTPError as exc:
                if is_profile_not_found(exc):
                    print(
                        f"ไม่มีข้อมูลรายละเอียด DBD สำหรับเลขทะเบียน: {normalize_tax_id(args.tax_id)}",
                        file=sys.stderr,
                    )
                    return 2
                print(f"เกิดข้อผิดพลาด: {exc}", file=sys.stderr)
                return 1
            printable_data = {**data, "details": details}
        output = Path(args.html).resolve()
        output.write_text(render_printable_html(printable_data), encoding="utf-8")
        print(f"สร้างไฟล์พิมพ์แล้ว: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
