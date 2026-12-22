"""Source-neutral ingestion orchestration with durable state and events."""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping

from .checkpoint import IngestionState
from .connector import SourceConnector
from .models import (
    ArtifactState,
    HealthResult,
    MaterializedRecord,
    RecordState,
    RunContext,
    StorageReceipt,
    build_artifact_storage_key,
    utc_now_iso,
)
from storage.base import StorageSink


_SECRET_RE = re.compile(
    r"(?i)(token|secret|password|authorization|cookie)\s*[:=]\s*[^,;\s]+"
)


@dataclass(frozen=True, slots=True)
class RecordStorageResult:
    stored: bool
    receipts: tuple[StorageReceipt, ...]
    error: str | None = None


@dataclass(frozen=True, slots=True)
class RunSummary:
    discovered: int = 0
    materialized: int = 0
    stored: int = 0
    rejected: int = 0
    failed: int = 0
    artifacts_stored: int = 0
    artifacts_failed: int = 0
    events_path: Path | None = None


class IngestionOrchestrator:
    def __init__(
        self,
        connector: SourceConnector,
        sink: StorageSink,
        state: IngestionState,
        *,
        retry_delays: tuple[float, ...] = (5.0, 30.0, 120.0),
        sleeper: Callable[[float], None] = time.sleep,
    ):
        if not retry_delays:
            raise ValueError("retry_delays must contain at least one delay")
        self.connector = connector
        self.sink = sink
        self.state = state
        self.retry_delays = retry_delays
        self.sleeper = sleeper

    def run_once(self, context: RunContext) -> RunSummary:
        self.state.start_run(context)
        self.state.recover_running_postprocess(utc_now_iso())
        events_path = context.run_root / "logs" / "ingestion.events.jsonl"
        events_path.parent.mkdir(parents=True, exist_ok=True)
        cursor = self.state.get_cursor(context.run_id)
        batch = self.connector.discover(context, cursor)
        counters = {
            "discovered": len(batch.candidates),
            "materialized": 0,
            "stored": 0,
            "rejected": 0,
            "failed": 0,
            "artifacts_stored": 0,
            "artifacts_failed": 0,
        }
        for candidate in batch.candidates:
            self._event(events_path, "record_discovered", context, record_id=candidate.source_record_id)
            try:
                materialized = self.connector.materialize(candidate, context.run_root / "workspace")
                counters["materialized"] += 1
                result = self.ingest_record(materialized, context, events_path)
                counters["artifacts_stored"] += sum(
                    receipt.status.value in {"stored", "already_stored"}
                    for receipt in result.receipts
                )
                counters["artifacts_failed"] += len(materialized.record.artifacts) - len(result.receipts)
                if result.stored:
                    counters["stored"] += 1
                else:
                    counters["failed"] += 1
            except Exception as exc:
                counters["failed"] += 1
                self._event(
                    events_path,
                    "record_failed",
                    context,
                    record_id=candidate.source_record_id,
                    error_category="materialize_failed",
                    error=_sanitize_error(exc),
                )
        if batch.next_cursor is not None:
            self.state.set_cursor(context.run_id, batch.next_cursor, utc_now_iso())
        return RunSummary(**counters, events_path=events_path)

    def ingest_record(
        self,
        materialized: MaterializedRecord,
        context: RunContext,
        events_path: Path | None = None,
    ) -> RecordStorageResult:
        record = materialized.record
        self._validate_record_context(record, context)
        self.state.upsert_record(record)
        for artifact in record.artifacts:
            self.state.upsert_artifact(artifact, run_id=context.run_id)
        receipts: list[StorageReceipt] = []
        for artifact in record.artifacts:
            source_path = materialized.artifact_paths[artifact.logical_artifact_key]
            stored_receipt = self._put_with_retry(artifact, source_path, context, events_path)
            if stored_receipt is None:
                self.state.set_artifact_state(
                    artifact.artifact_id,
                    ArtifactState.STORAGE_FAILED.value,
                    "storage attempts exhausted",
                )
                self.state.set_record_state(
                    record.source_id,
                    record.source_record_id,
                    record.record_version_id,
                    RecordState.VALIDATED.value,
                    "one or more artifacts failed storage",
                )
                return RecordStorageResult(False, tuple(receipts), "storage attempts exhausted")
            receipts.append(stored_receipt)
        commit = self.sink.commit_record(record, receipts)
        for receipt in receipts:
            self.state.record_storage_attempt(receipt)
            self.state.set_artifact_state(receipt.artifact_id, ArtifactState.STORED.value)
        self.state.set_record_state(
            record.source_id,
            record.source_record_id,
            record.record_version_id,
            RecordState.STORED.value,
        )
        self.state.queue_postprocess(
            context.run_id,
            record.source_record_id,
            record.record_version_id,
            utc_now_iso(),
        )
        if events_path is not None:
            self._event(
                events_path,
                "record_stored",
                context,
                record_id=record.source_record_id,
                artifact_count=len(receipts),
            )
        return RecordStorageResult(commit.stored, tuple(receipts))

    @staticmethod
    def _validate_record_context(record, context: RunContext) -> None:
        """Reject a cross-run or non-canonical record before it changes state/storage."""

        if record.source_id != context.source_id:
            raise ValueError("record source_id does not match the run context")
        if record.run_id != context.run_id:
            raise ValueError("record run_id does not match the run context")
        if record.partition_key != context.partition_key:
            raise ValueError("record partition_key does not match the run context")
        if record.partition_kind != context.partition_kind:
            raise ValueError("record partition_kind does not match the run context")
        for artifact in record.artifacts:
            expected_key = build_artifact_storage_key(
                source_id=record.source_id,
                partition_key=record.partition_key,
                source_record_id=record.source_record_id,
                record_version_id=record.record_version_id,
                logical_artifact_key=artifact.logical_artifact_key,
            )
            if artifact.storage_key != expected_key:
                raise ValueError("artifact storage_key does not use the canonical raw layout")

    def _put_with_retry(
        self,
        artifact: Any,
        source_path: Path,
        context: RunContext,
        events_path: Path | None,
    ) -> StorageReceipt | None:
        for attempt, delay in enumerate(self.retry_delays, start=1):
            try:
                receipt = self.sink.put_artifact(artifact, source_path)
                if receipt.attempt != attempt:
                    receipt = StorageReceipt(
                        artifact_id=receipt.artifact_id,
                        storage_backend=receipt.storage_backend,
                        storage_key=receipt.storage_key,
                        stored_at=receipt.stored_at,
                        expected_size_bytes=receipt.expected_size_bytes,
                        verified_size_bytes=receipt.verified_size_bytes,
                        expected_sha256=receipt.expected_sha256,
                        verified_sha256=receipt.verified_sha256,
                        status=receipt.status,
                        attempt=attempt,
                    )
                if events_path is not None:
                    self._event(
                        events_path,
                        "artifact_stored",
                        context,
                        record_id=artifact.source_record_id,
                        artifact_id=artifact.artifact_id,
                        attempt=attempt,
                        status=receipt.status.value,
                    )
                return receipt
            except Exception as exc:
                if events_path is not None:
                    self._event(
                        events_path,
                        "artifact_storage_retry",
                        context,
                        record_id=artifact.source_record_id,
                        artifact_id=artifact.artifact_id,
                        attempt=attempt,
                        error_category="storage_transient",
                        error=_sanitize_error(exc),
                    )
                if attempt < len(self.retry_delays):
                    self.sleeper(delay)
        return None

    @staticmethod
    def _event(path: Path, event: str, context: RunContext, **fields: Any) -> None:
        payload = {
            "event": event,
            "timestamp": utc_now_iso(),
            "run_id": context.run_id,
            "source_id": context.source_id,
            **fields,
        }
        with path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + "\n")


def _sanitize_error(exc: BaseException) -> str:
    message = _SECRET_RE.sub(r"\1=<redacted>", str(exc))
    return message[:500] or exc.__class__.__name__
