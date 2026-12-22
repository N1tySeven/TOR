#!/usr/bin/env python3
"""Convert a local DBD report HTML file to PDF with a Chromium browser."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Sequence


class PdfConversionError(RuntimeError):
    """Raised when the selected browser cannot produce a PDF file."""


def configure_output_encoding(stream: object) -> None:
    if hasattr(stream, "reconfigure") and getattr(stream, "encoding", "").lower() != "utf-8":
        stream.reconfigure(encoding="utf-8", errors="replace")


def find_browser_executable() -> Path:
    """Find Microsoft Edge first, then Google Chrome, on a Windows host."""
    configured = os.environ.get("DBD_PDF_BROWSER")
    if configured:
        candidate = Path(configured).expanduser()
        if candidate.is_file():
            return candidate
        raise PdfConversionError(f"DBD_PDF_BROWSER does not exist: {candidate}")

    roots = [
        os.environ.get("ProgramFiles(x86)"),
        os.environ.get("ProgramW6432"),
        os.environ.get("ProgramFiles"),
        os.environ.get("LOCALAPPDATA"),
    ]
    relative_paths = (
        Path("Google/Chrome/Application/chrome.exe"),
        Path("Microsoft/Edge/Application/msedge.exe"),
    )
    for relative_path in relative_paths:
        for root in roots:
            if not root:
                continue
            candidate = Path(root) / relative_path
            if candidate.is_file():
                return candidate

    for executable in ("chrome.exe", "msedge.exe", "chrome", "msedge"):
        found = shutil.which(executable)
        if found:
            return Path(found)
    raise PdfConversionError(
        "ไม่พบ Microsoft Edge หรือ Google Chrome สำหรับสร้าง PDF "
        "(ตั้งค่า DBD_PDF_BROWSER เพื่อระบุไฟล์ browser ได้)"
    )


def _browser_command(browser_executable: str | Path | Sequence[str | Path]) -> list[str]:
    if isinstance(browser_executable, (str, Path)):
        return [str(browser_executable)]
    command = [str(value) for value in browser_executable]
    if not command:
        raise PdfConversionError("browser command must not be empty")
    return command


def convert_html_to_pdf(
    html_file: Path,
    pdf_file: Path,
    *,
    browser_executable: str | Path | Sequence[str | Path] | None = None,
    timeout: int = 60,
) -> Path:
    """Print one local HTML document to a nonempty PDF and return its path."""
    source = Path(html_file).resolve()
    destination = Path(pdf_file).resolve()
    if not source.is_file():
        raise PdfConversionError(f"HTML input does not exist: {source}")
    if destination.suffix.lower() != ".pdf":
        raise PdfConversionError(f"PDF output must end in .pdf: {destination}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    browser = browser_executable if browser_executable is not None else find_browser_executable()
    with tempfile.TemporaryDirectory(prefix="dbd-pdf-browser-") as profile_directory:
        command = _browser_command(browser) + [
            "--headless=new",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--user-data-dir={profile_directory}",
            f"--print-to-pdf={destination}",
            source.as_uri(),
        ]
        try:
            completed = subprocess.run(
                command,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
                check=False,
            )
        except OSError as exc:
            raise PdfConversionError(f"ไม่สามารถเปิด browser เพื่อสร้าง PDF: {exc}") from exc
        except subprocess.TimeoutExpired as exc:
            raise PdfConversionError(f"หมดเวลาสร้าง PDF หลัง {timeout} วินาที") from exc

    if completed.returncode != 0:
        details = (completed.stderr or completed.stdout).strip()
        raise PdfConversionError(f"browser สร้าง PDF ไม่สำเร็จ (exit {completed.returncode}): {details}")
    if not destination.is_file() or destination.stat().st_size == 0:
        raise PdfConversionError("browser จบการทำงานแต่ไม่พบ PDF ที่สร้างได้")
    return destination


def main(argv: list[str] | None = None) -> int:
    configure_output_encoding(sys.stdout)
    configure_output_encoding(sys.stderr)
    parser = argparse.ArgumentParser(description="แปลง HTML รายงาน DBD เป็น PDF")
    parser.add_argument("--html", required=True, metavar="FILE", help="ไฟล์ HTML ต้นทาง")
    parser.add_argument("--pdf", required=True, metavar="FILE", help="ไฟล์ PDF ปลายทาง")
    parser.add_argument("--browser", metavar="EXE", help="ระบุ msedge.exe หรือ chrome.exe")
    parser.add_argument("--timeout", type=int, default=60, help="เวลารอ browser สูงสุด (วินาที)")
    args = parser.parse_args(argv)
    try:
        result = convert_html_to_pdf(
            Path(args.html),
            Path(args.pdf),
            browser_executable=args.browser,
            timeout=args.timeout,
        )
    except PdfConversionError as exc:
        print(f"เกิดข้อผิดพลาด: {exc}", file=sys.stderr)
        return 1
    print(f"สร้าง PDF แล้ว: {result}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
