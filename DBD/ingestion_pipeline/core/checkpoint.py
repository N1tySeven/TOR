"""Durable SQLite state for V8 ingestion and rollover recovery."""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Mapping

from .models import RawArtifact, SourceRecord, StorageReceipt


class StateStoreError(RuntimeError):
    """Raised when a durable ingestion state operation cannot complete."""


class IngestionState:
    def __init__(self, database_path: Path):
        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA busy_timeout=5000")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            with connection:
                yield connection
        except sqlite3.Error as exc:
            raise StateStoreError(str(exc)) from exc
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL,
                    logical_date TEXT NOT NULL,
                    partition_key TEXT,
                    partition_kind TEXT,
                    status TEXT NOT NULL,
                    completion_reason TEXT,
                    started_at TEXT NOT NULL,
                    cutoff_at TEXT,
                    completed_at TEXT,
                    counters_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS records (
                    source_id TEXT NOT NULL,
                    source_record_id TEXT NOT NULL,
                    record_version_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    record_type TEXT NOT NULL,
                    partition_key TEXT,
                    partition_kind TEXT,
                    retrieved_at TEXT NOT NULL,
                    source_metadata_json TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'discovered',
                    last_error TEXT,
                    PRIMARY KEY (source_id, source_record_id, record_version_id),
                    FOREIGN KEY (run_id) REFERENCES runs(run_id)
                );
                CREATE TABLE IF NOT EXISTS artifacts (
                    artifact_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    source_id TEXT NOT NULL,
                    source_record_id TEXT NOT NULL,
                    record_version_id TEXT NOT NULL,
                    logical_artifact_key TEXT NOT NULL,
                    declared_media_type TEXT NOT NULL,
                    detected_media_type TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    storage_key TEXT NOT NULL,
                    retrieved_at TEXT NOT NULL,
                    source_artifact_id TEXT,
                    original_filename TEXT,
                    parent_artifact_id TEXT,
                    state TEXT NOT NULL DEFAULT 'discovered',
                    last_error TEXT,
                    FOREIGN KEY (run_id) REFERENCES runs(run_id)
                );
                CREATE TABLE IF NOT EXISTS storage_attempts (
                    attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    artifact_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    storage_backend TEXT NOT NULL,
                    storage_key TEXT NOT NULL,
                    stored_at TEXT NOT NULL,
                    expected_size_bytes INTEGER NOT NULL,
                    verified_size_bytes INTEGER NOT NULL,
                    expected_sha256 TEXT NOT NULL,
                    verified_sha256 TEXT NOT NULL,
                    status TEXT NOT NULL,
                    UNIQUE (artifact_id, attempt)
                );
                CREATE TABLE IF NOT EXISTS connector_cursors (
                    run_id TEXT PRIMARY KEY,
                    cursor_json TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS postprocess_tasks (
                    run_id TEXT NOT NULL,
                    source_record_id TEXT NOT NULL,
                    record_version_id TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'queued',
                    last_error TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (run_id, source_record_id, record_version_id)
                );
                """
            )
            self._ensure_column(connection, "runs", "partition_key", "TEXT")
            self._ensure_column(connection, "runs", "partition_kind", "TEXT")
            self._ensure_column(connection, "records", "partition_key", "TEXT")
            self._ensure_column(connection, "records", "partition_kind", "TEXT")

    @staticmethod
    def _ensure_column(
        connection: sqlite3.Connection, table: str, column: str, column_type: str
    ) -> None:
        columns = {
            str(row["name"])
            for row in connection.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if column not in columns:
            connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_type}")

    def start_run(self, context: Any) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO runs (
                    run_id, source_id, logical_date, partition_key, partition_kind,
                    status, started_at, cutoff_at
                ) VALUES (?, ?, ?, ?, ?, 'open', ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    source_id=excluded.source_id,
                    logical_date=excluded.logical_date,
                    partition_key=excluded.partition_key,
                    partition_kind=excluded.partition_kind,
                    started_at=excluded.started_at,
                    cutoff_at=COALESCE(excluded.cutoff_at, runs.cutoff_at)
                """,
                (
                    context.run_id,
                    context.source_id,
                    context.logical_date,
                    context.partition_key,
                    context.partition_kind,
                    context.started_at,
                    context.cutoff_at,
                ),
            )

    def upsert_record(self, record: SourceRecord) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO records (
                    source_id, source_record_id, record_version_id, run_id,
                    record_type, partition_key, partition_kind, retrieved_at, source_metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_id, source_record_id, record_version_id) DO UPDATE SET
                    run_id=excluded.run_id,
                    record_type=excluded.record_type,
                    partition_key=excluded.partition_key,
                    partition_kind=excluded.partition_kind,
                    retrieved_at=excluded.retrieved_at,
                    source_metadata_json=excluded.source_metadata_json
                """,
                (
                    record.source_id,
                    record.source_record_id,
                    record.record_version_id,
                    record.run_id,
                    record.record_type,
                    record.partition_key,
                    record.partition_kind,
                    record.retrieved_at,
                    json.dumps(record.source_metadata, ensure_ascii=False, sort_keys=True),
                ),
            )

    def upsert_artifact(self, artifact: RawArtifact, *, run_id: str) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO artifacts (
                    artifact_id, run_id, source_id, source_record_id, record_version_id,
                    logical_artifact_key, declared_media_type, detected_media_type,
                    size_bytes, sha256, storage_key, retrieved_at, source_artifact_id,
                    original_filename, parent_artifact_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(artifact_id) DO UPDATE SET
                    run_id=excluded.run_id,
                    storage_key=excluded.storage_key,
                    size_bytes=excluded.size_bytes,
                    sha256=excluded.sha256
                """,
                (
                    artifact.artifact_id,
                    run_id,
                    artifact.source_id,
                    artifact.source_record_id,
                    artifact.record_version_id,
                    artifact.logical_artifact_key,
                    artifact.declared_media_type,
                    artifact.detected_media_type,
                    artifact.size_bytes,
                    artifact.sha256,
                    artifact.storage_key,
                    artifact.retrieved_at,
                    artifact.source_artifact_id,
                    artifact.original_filename,
                    artifact.parent_artifact_id,
                ),
            )

    def set_record_state(self, source_id: str, source_record_id: str, record_version_id: str, state: str, error: str | None = None) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE records SET state = ?, last_error = ?
                WHERE source_id = ? AND source_record_id = ? AND record_version_id = ?
                """,
                (state, error, source_id, source_record_id, record_version_id),
            )

    def set_artifact_state(self, artifact_id: str, state: str, error: str | None = None) -> None:
        with self._connection() as connection:
            connection.execute(
                "UPDATE artifacts SET state = ?, last_error = ? WHERE artifact_id = ?",
                (state, error, artifact_id),
            )

    def record_storage_attempt(self, receipt: StorageReceipt) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO storage_attempts (
                    artifact_id, attempt, storage_backend, storage_key, stored_at,
                    expected_size_bytes, verified_size_bytes, expected_sha256,
                    verified_sha256, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(artifact_id, attempt) DO UPDATE SET
                    storage_key=excluded.storage_key,
                    stored_at=excluded.stored_at,
                    verified_size_bytes=excluded.verified_size_bytes,
                    verified_sha256=excluded.verified_sha256,
                    status=excluded.status
                """,
                (
                    receipt.artifact_id,
                    receipt.attempt,
                    receipt.storage_backend,
                    receipt.storage_key,
                    receipt.stored_at,
                    receipt.expected_size_bytes,
                    receipt.verified_size_bytes,
                    receipt.expected_sha256,
                    receipt.verified_sha256,
                    receipt.status.value,
                ),
            )

    def set_cursor(self, run_id: str, cursor: Mapping[str, Any] | None, updated_at: str) -> None:
        payload = None if cursor is None else json.dumps(cursor, ensure_ascii=False, sort_keys=True)
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO connector_cursors (run_id, cursor_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET cursor_json=excluded.cursor_json, updated_at=excluded.updated_at
                """,
                (run_id, payload, updated_at),
            )

    def get_cursor(self, run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT cursor_json FROM connector_cursors WHERE run_id = ?", (run_id,)
            ).fetchone()
        if row is None or row["cursor_json"] is None:
            return None
        return dict(json.loads(row["cursor_json"]))

    def pending_artifacts(self, run_id: str) -> list[RawArtifact]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM artifacts
                WHERE run_id = ? AND state IN ('discovered', 'validated', 'storing', 'storage_failed')
                ORDER BY source_record_id, logical_artifact_key
                """,
                (run_id,),
            ).fetchall()
        return [
            RawArtifact(
                artifact_id=row["artifact_id"],
                source_id=row["source_id"],
                source_record_id=row["source_record_id"],
                record_version_id=row["record_version_id"],
                logical_artifact_key=row["logical_artifact_key"],
                declared_media_type=row["declared_media_type"],
                detected_media_type=row["detected_media_type"],
                size_bytes=row["size_bytes"],
                sha256=row["sha256"],
                storage_key=row["storage_key"],
                retrieved_at=row["retrieved_at"],
                source_artifact_id=row["source_artifact_id"],
                original_filename=row["original_filename"],
                parent_artifact_id=row["parent_artifact_id"],
            )
            for row in rows
        ]

    def queue_postprocess(self, run_id: str, source_record_id: str, record_version_id: str, updated_at: str) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO postprocess_tasks (run_id, source_record_id, record_version_id, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(run_id, source_record_id, record_version_id) DO NOTHING
                """,
                (run_id, source_record_id, record_version_id, updated_at),
            )

    def set_postprocess_state(self, run_id: str, source_record_id: str, record_version_id: str, state: str, updated_at: str, error: str | None = None) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE postprocess_tasks
                SET status = ?, last_error = ?, updated_at = ?
                WHERE run_id = ? AND source_record_id = ? AND record_version_id = ?
                """,
                (state, error, updated_at, run_id, source_record_id, record_version_id),
            )

    def recover_running_postprocess(self, updated_at: str) -> int:
        with self._connection() as connection:
            result = connection.execute(
                "UPDATE postprocess_tasks SET status = 'queued', updated_at = ? WHERE status = 'running'",
                (updated_at,),
            )
        return int(result.rowcount)

    def mark_run_complete(
        self,
        run_id: str,
        completion_reason: str,
        counters: Mapping[str, int],
        completed_at: str,
    ) -> None:
        if any(not isinstance(value, int) or value < 0 for value in counters.values()):
            raise ValueError("run counters must be non-negative integers")
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE runs SET status = 'complete', completion_reason = ?,
                    counters_json = ?, completed_at = ? WHERE run_id = ?
                """,
                (
                    completion_reason,
                    json.dumps(dict(counters), sort_keys=True),
                    completed_at,
                    run_id,
                ),
            )

    def set_run_status(
        self,
        run_id: str,
        status: str,
        *,
        completion_reason: str | None = None,
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE runs
                SET status = ?, completion_reason = COALESCE(?, completion_reason)
                WHERE run_id = ?
                """,
                (status, completion_reason, run_id),
            )

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["counters"] = json.loads(result.pop("counters_json"))
        return result
