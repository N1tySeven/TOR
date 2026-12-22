"""Production 17:00 rollover orchestration for a closed source day."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import date, datetime, time as clock_time, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

from .checkpoint import IngestionState
from .ingestion import IngestionOrchestrator, RunSummary
from .models import RunContext, RunStatus, utc_now_iso


@dataclass(frozen=True, slots=True)
class RolloverResult:
    summary: RunSummary
    completion_marker: Path
    postprocess_completed: int
    postprocess_failed: int
    postprocess_timed_out: int
    skipped_at_rollover: int


def logical_source_date(now: datetime, rollover_time: clock_time = clock_time(17, 0)) -> date:
    """Return today's date at/after rollover, otherwise the previous date."""

    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    local = now
    if local.timetz().replace(tzinfo=None) >= rollover_time:
        return local.date()
    return local.date() - timedelta(days=1)


class RolloverController:
    def __init__(
        self,
        state: IngestionState,
        *,
        drain_timeout_seconds: int = 600,
        poll_seconds: float = 1.0,
        sleeper: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        if drain_timeout_seconds < 0:
            raise ValueError("drain_timeout_seconds must be non-negative")
        self.state = state
        self.drain_timeout_seconds = drain_timeout_seconds
        self.poll_seconds = poll_seconds
        self.sleeper = sleeper
        self.clock = clock

    def close_run(
        self,
        context: RunContext,
        orchestrator: IngestionOrchestrator,
        postprocess_hook,
        *,
        drain_ready: Callable[[], bool] | None = None,
    ) -> RolloverResult:
        self.state.start_run(context)
        self.state.set_run_status(
            context.run_id,
            RunStatus.CLOSING.value,
            completion_reason="production_rollover",
        )
        self._drain(drain_ready)
        self.state.set_run_status(context.run_id, RunStatus.STORING_RAW.value)
        summary = orchestrator.run_once(context)
        self.state.set_run_status(context.run_id, RunStatus.LEGACY_POSTPROCESS.value)
        postprocess_completed = postprocess_failed = postprocess_timed_out = 0
        for project_dir in self._ready_projects(context.source_output):
            result = postprocess_hook.run(project_dir, context.run_root / "processed_output")
            postprocess_completed += result.completed_files
            postprocess_failed += result.failed_files
            postprocess_timed_out += result.timed_out_files
        skipped = self._partial_projects(context.source_output)
        counters = {
            "discovered": summary.discovered,
            "materialized": summary.materialized,
            "stored": summary.stored,
            "rejected": summary.rejected,
            "failed": summary.failed,
            "artifacts_stored": summary.artifacts_stored,
            "artifacts_failed": summary.artifacts_failed,
            "postprocess_completed": postprocess_completed,
            "postprocess_failed": postprocess_failed,
            "postprocess_timed_out": postprocess_timed_out,
            "skipped_at_rollover": skipped,
        }
        completed_at = utc_now_iso()
        self.state.mark_run_complete(
            context.run_id,
            "production_rollover",
            counters,
            completed_at,
        )
        marker = context.run_root / "_RUN_COMPLETE.json"
        temporary = marker.with_suffix(".json.tmp")
        temporary.write_text(
            json.dumps(
                {
                    "version": 1,
                    "run_id": context.run_id,
                    "source_id": context.source_id,
                    "logical_date": context.logical_date,
                    "status": "complete",
                    "completion_reason": "production_rollover",
                    "completed_at": completed_at,
                    "statistics": counters,
                },
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            ),
            encoding="utf-8",
        )
        temporary.replace(marker)
        return RolloverResult(
            summary=summary,
            completion_marker=marker,
            postprocess_completed=postprocess_completed,
            postprocess_failed=postprocess_failed,
            postprocess_timed_out=postprocess_timed_out,
            skipped_at_rollover=skipped,
        )

    def _drain(self, drain_ready: Callable[[], bool] | None) -> None:
        if drain_ready is None:
            return
        deadline = self.clock() + self.drain_timeout_seconds
        while not drain_ready():
            if self.clock() >= deadline:
                return
            self.sleeper(min(self.poll_seconds, max(0.0, deadline - self.clock())))

    @staticmethod
    def _ready_projects(source_output: Path) -> list[Path]:
        if not source_output.is_dir():
            return []
        return [
            path
            for path in sorted(source_output.iterdir(), key=lambda item: item.name)
            if path.is_dir()
            and path.name != ".partial"
            and (path / ".download-complete").is_file()
        ]

    @staticmethod
    def _partial_projects(source_output: Path) -> int:
        partial_root = source_output / ".partial"
        return sum(1 for path in partial_root.iterdir() if path.is_dir()) if partial_root.is_dir() else 0


def bangkok_now() -> datetime:
    return datetime.now(ZoneInfo("Asia/Bangkok"))
