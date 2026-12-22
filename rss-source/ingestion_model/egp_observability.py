"""Build a read-only daily health report for the e-GP raw-data pipeline."""

from __future__ import annotations

import argparse
import json
import sqlite3
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        raw = path.read_bytes()
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            # Windows PowerShell 5.1 writes Set-Content -Encoding utf8 JSON
            # as UTF-16. Accept that legacy encoding for connector results.
            text = raw.decode("utf-16")
        payload = json.loads(text)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _string_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return sorted({item for item in value if isinstance(item, str) and item})


def _scraper_summary(output_dir: Path) -> tuple[dict[str, Any], dict[str, int]]:
    state = _read_json(output_dir / "state.json") or {}
    checkpoint_ids = _string_list(state.get("completed_project_ids"))
    completed_ids: list[str] = []
    invalid_manifest_ids: list[str] = []
    raw_count = 0
    raw_bytes = 0

    if output_dir.is_dir():
        for project_dir in sorted(output_dir.iterdir(), key=lambda item: item.name):
            if not project_dir.is_dir() or project_dir.name == ".partial":
                continue
            if not (project_dir / ".download-complete").is_file():
                continue
            completed_ids.append(project_dir.name)
            manifest = _read_json(project_dir / "download-manifest.json")
            files = manifest.get("files") if manifest else None
            if not isinstance(files, list):
                invalid_manifest_ids.append(project_dir.name)
                continue
            for item in files:
                if not isinstance(item, dict) or item.get("artifact_role") != "source_artifact":
                    continue
                relative_path = item.get("path")
                if not isinstance(relative_path, str):
                    invalid_manifest_ids.append(project_dir.name)
                    break
                candidate = (project_dir / relative_path).resolve()
                try:
                    candidate.relative_to(project_dir.resolve())
                except ValueError:
                    invalid_manifest_ids.append(project_dir.name)
                    break
                if not candidate.is_file():
                    invalid_manifest_ids.append(project_dir.name)
                    break
                raw_count += 1
                raw_bytes += candidate.stat().st_size

    partial_root = output_dir / ".partial"
    partial_ids = (
        sorted(item.name for item in partial_root.iterdir() if item.is_dir())
        if partial_root.is_dir()
        else []
    )
    completed_ids = sorted(set(completed_ids))
    return (
        {
            "checkpoint_completed_projects": len(checkpoint_ids),
            "completed_projects": len(completed_ids),
            "completed_project_ids": completed_ids,
            "checkpoint_missing_completion_marker_ids": sorted(set(checkpoint_ids) - set(completed_ids)),
            "partial_project_ids": partial_ids,
            "completed_pages": len(state.get("completed_pages", []))
            if isinstance(state.get("completed_pages"), list)
            else 0,
            "page_to_snapshot": state.get("page_to_snapshot"),
            "invalid_manifest_project_ids": sorted(set(invalid_manifest_ids)),
        },
        {"count": raw_count, "bytes": raw_bytes},
    )


def _event_summary(events_path: Path) -> tuple[Counter[str], set[str]]:
    counts: Counter[str] = Counter()
    failed_ids: set[str] = set()
    if not events_path.is_file():
        return counts, failed_ids
    for line in events_path.read_text(encoding="utf-8").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict) or not isinstance(event.get("event"), str):
            continue
        counts[event["event"]] += 1
        if event["event"] == "record_failed" and isinstance(event.get("record_id"), str):
            failed_ids.add(event["record_id"])
    return counts, failed_ids


def _project_id_summary(project_ids: set[str] | list[str], *, limit: int = 100) -> dict[str, Any]:
    ids = sorted(set(project_ids))
    return {
        "count": len(ids),
        "ids": ids[:limit],
        "truncated": len(ids) > limit,
    }


def _ingestion_summary(connector_run_dir: Path | None, completed_ids: list[str]) -> dict[str, Any]:
    if connector_run_dir is None:
        return {
            "status": "not_started",
            "stored_projects": {"count": 0},
            "awaiting_ingestion_projects": _project_id_summary(completed_ids),
            "pending_projects": _project_id_summary([]),
            "failed_projects": _project_id_summary([]),
            "stored_artifacts": 0,
            "stored_bytes": 0,
            "artifact_storage_retry_count": 0,
            "event_counts": {},
        }

    result = _read_json(connector_run_dir / "connector-result.json") or {}
    status = str(result.get("status") or "running")
    events, failed_ids = _event_summary(connector_run_dir / "logs" / "ingestion.events.jsonl")
    stored_ids: set[str] = set()
    stored_artifacts = 0
    stored_bytes = 0
    database = connector_run_dir / "state" / "ingestion.sqlite3"
    if database.is_file():
        try:
            connection = sqlite3.connect(database)
            record_rows = connection.execute(
                "SELECT source_record_id, state, last_error FROM records"
            ).fetchall()
            artifact_rows = connection.execute(
                "SELECT state, size_bytes FROM artifacts"
            ).fetchall()
            connection.close()
            for project_id, state, error in record_rows:
                if state == "stored":
                    stored_ids.add(str(project_id))
                elif error:
                    failed_ids.add(str(project_id))
            for state, size in artifact_rows:
                if state == "stored":
                    stored_artifacts += 1
                    stored_bytes += int(size)
        except sqlite3.Error:
            status = "state_unreadable"

    completed = set(completed_ids)
    return {
        "status": status,
        "stored_projects": {"count": len(stored_ids)},
        "awaiting_ingestion_projects": _project_id_summary([]),
        "pending_projects": _project_id_summary(completed - stored_ids),
        "failed_projects": _project_id_summary(failed_ids),
        "stored_artifacts": stored_artifacts,
        "stored_bytes": stored_bytes,
        "artifact_storage_retry_count": events["artifact_storage_retry"],
        "event_counts": dict(sorted(events.items())),
    }


def build_daily_report(
    *, output_dir: Path, connector_run_dir: Path | None, logical_date: str
) -> dict[str, Any]:
    output_dir = Path(output_dir).resolve()
    connector_path = Path(connector_run_dir).resolve() if connector_run_dir else None
    scraper, raw_artifacts = _scraper_summary(output_dir)
    ingestion = _ingestion_summary(connector_path, scraper["completed_project_ids"])
    return {
        "version": 1,
        "source_id": "egp",
        "logical_date": logical_date,
        "generated_at": _utc_now(),
        "output_directory": str(output_dir),
        "connector_run_directory": str(connector_path) if connector_path else None,
        "scraper": scraper,
        "raw_artifacts": raw_artifacts,
        "ingestion": ingestion,
    }


def write_daily_report(
    *, output_dir: Path, connector_run_dir: Path | None, logical_date: str, report_path: Path
) -> dict[str, Any]:
    report = build_daily_report(
        output_dir=output_dir,
        connector_run_dir=connector_run_dir,
        logical_date=logical_date,
    )
    report_path = Path(report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = report_path.with_suffix(report_path.suffix + ".tmp")
    temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    temporary.replace(report_path)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--connector-run", type=Path)
    parser.add_argument("--logical-date", required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = write_daily_report(
        output_dir=args.output,
        connector_run_dir=args.connector_run,
        logical_date=args.logical_date,
        report_path=args.report,
    )
    print(
        "observability summary: "
        f"completed={report['scraper']['completed_projects']} "
        f"stored={report['ingestion']['stored_projects']['count']} "
        f"pending={report['ingestion']['pending_projects']['count']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
