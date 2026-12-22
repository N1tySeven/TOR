"""Typed, source-neutral contracts used by the V8 ingestion boundary."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Iterable, Mapping


_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_PARTITION_KINDS = frozenset({"logical_date", "snapshot", "batch", "period"})


class RunStatus(StrEnum):
    OPEN = "open"
    CLOSING = "closing"
    STORING_RAW = "storing_raw"
    LEGACY_POSTPROCESS = "legacy_postprocess"
    COMPLETE = "complete"


class RecordState(StrEnum):
    DISCOVERED = "discovered"
    VALIDATED = "validated"
    STORED = "stored"
    REJECTED = "rejected"


class ArtifactState(StrEnum):
    DISCOVERED = "discovered"
    VALIDATED = "validated"
    STORING = "storing"
    STORED = "stored"
    STORAGE_FAILED = "storage_failed"


class StorageStatus(StrEnum):
    STORED = "stored"
    ALREADY_STORED = "already_stored"
    STORAGE_CONFLICT = "storage_conflict"
    STORAGE_FAILED = "storage_failed"


def _require_text(value: str, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()


def _canonical_parts(parts: Iterable[str]) -> str:
    return "\x1f".join(_require_text(str(part), "identity part") for part in parts)


def _digest(parts: Iterable[str]) -> str:
    return hashlib.sha256(_canonical_parts(parts).encode("utf-8")).hexdigest()


def _normalize_sha256(value: str) -> str:
    value = _require_text(value, "sha256").lower()
    if not _SHA256_RE.fullmatch(value):
        raise ValueError("sha256 must contain exactly 64 lowercase hexadecimal characters")
    return value


def _require_path_segment(value: str, field_name: str) -> str:
    """Return one portable object-key segment without changing its identity."""

    value = _require_text(value, field_name)
    if value in {".", ".."} or "/" in value or "\\" in value or "\x00" in value:
        raise ValueError(f"{field_name} must be one safe path segment")
    return value


def normalize_partition_key(value: str) -> str:
    """Validate a source-defined partition used in the canonical raw layout."""

    return _require_path_segment(value, "partition_key")


def normalize_partition_kind(value: str) -> str:
    value = _require_text(value, "partition_kind")
    if value not in _PARTITION_KINDS:
        raise ValueError(
            "partition_kind must be one of: " + ", ".join(sorted(_PARTITION_KINDS))
        )
    return value


def _normalize_logical_artifact_key(value: str) -> str:
    value = _require_text(value, "logical_artifact_key").replace("\\", "/")
    parts = value.split("/")
    if any(not part or part in {".", ".."} or "\x00" in part for part in parts):
        raise ValueError("logical_artifact_key must be a relative safe path")
    return "/".join(parts)


def build_artifact_storage_key(
    *,
    source_id: str,
    partition_key: str,
    source_record_id: str,
    record_version_id: str,
    logical_artifact_key: str,
) -> str:
    """Build the sole canonical raw object key for a source artifact."""

    return "/".join(
        (
            "raw",
            _require_path_segment(source_id, "source_id"),
            normalize_partition_key(partition_key),
            _require_path_segment(source_record_id, "source_record_id"),
            _require_path_segment(record_version_id, "record_version_id"),
            "artifacts",
            _normalize_logical_artifact_key(logical_artifact_key),
        )
    )


def build_record_version_id(
    source_id: str,
    source_record_id: str,
    connector_schema_version: str,
    logical_artifacts: Iterable[tuple[str, str]],
) -> str:
    """Return a stable version ID for one exact source-record byte set."""

    source_id = _require_text(source_id, "source_id")
    source_record_id = _require_text(source_record_id, "source_record_id")
    connector_schema_version = _require_text(
        connector_schema_version, "connector_schema_version"
    )
    normalized = sorted(
        (
            _require_text(str(logical_key), "logical_artifact_key"),
            _normalize_sha256(sha256),
        )
        for logical_key, sha256 in logical_artifacts
    )
    if not normalized:
        raise ValueError("logical_artifacts must contain at least one artifact")
    digest = _digest(
        [source_id, source_record_id, connector_schema_version]
        + [part for pair in normalized for part in pair]
    )
    return f"rv-{digest}"


def build_artifact_id(
    source_id: str,
    source_record_id: str,
    record_version_id: str,
    logical_artifact_key: str,
    sha256: str,
) -> str:
    """Return an ID independent of the temporary source workspace path."""

    return "art-" + _digest(
        [
            _require_text(source_id, "source_id"),
            _require_text(source_record_id, "source_record_id"),
            _require_text(record_version_id, "record_version_id"),
            _require_text(logical_artifact_key, "logical_artifact_key"),
            _normalize_sha256(sha256),
        ]
    )


@dataclass(frozen=True, slots=True)
class RawArtifact:
    artifact_id: str
    source_id: str
    source_record_id: str
    record_version_id: str
    logical_artifact_key: str
    declared_media_type: str
    detected_media_type: str
    size_bytes: int
    sha256: str
    storage_key: str
    retrieved_at: str
    source_artifact_id: str | None = None
    original_filename: str | None = None
    parent_artifact_id: str | None = None

    def __post_init__(self) -> None:
        for name in (
            "artifact_id",
            "source_id",
            "source_record_id",
            "record_version_id",
            "logical_artifact_key",
            "declared_media_type",
            "detected_media_type",
            "storage_key",
            "retrieved_at",
        ):
            _require_text(getattr(self, name), name)
        if not isinstance(self.size_bytes, int) or self.size_bytes < 0:
            raise ValueError("size_bytes must be a non-negative integer")
        _normalize_sha256(self.sha256)
        if self.source_artifact_id is not None:
            _require_text(self.source_artifact_id, "source_artifact_id")
        if self.original_filename is not None:
            _require_text(self.original_filename, "original_filename")
        if self.parent_artifact_id is not None:
            _require_text(self.parent_artifact_id, "parent_artifact_id")


@dataclass(frozen=True, slots=True)
class SourceRecord:
    source_id: str
    source_record_id: str
    record_type: str
    record_version_id: str
    partition_key: str
    partition_kind: str
    run_id: str
    retrieved_at: str
    artifacts: tuple[RawArtifact, ...]
    source_metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in (
            "source_id",
            "source_record_id",
            "record_type",
            "record_version_id",
            "partition_key",
            "partition_kind",
            "run_id",
            "retrieved_at",
        ):
            _require_text(getattr(self, name), name)
        normalize_partition_key(self.partition_key)
        normalize_partition_kind(self.partition_kind)
        if not self.artifacts:
            raise ValueError("artifacts must contain at least one RawArtifact")
        if any(artifact.source_record_id != self.source_record_id for artifact in self.artifacts):
            raise ValueError("every artifact must belong to the SourceRecord")
        if any(artifact.record_version_id != self.record_version_id for artifact in self.artifacts):
            raise ValueError("every artifact must use the SourceRecord version")


@dataclass(frozen=True, slots=True)
class StorageReceipt:
    artifact_id: str
    storage_backend: str
    storage_key: str
    stored_at: str
    expected_size_bytes: int
    verified_size_bytes: int
    expected_sha256: str
    verified_sha256: str
    status: StorageStatus
    attempt: int = 1

    def __post_init__(self) -> None:
        for name in (
            "artifact_id",
            "storage_backend",
            "storage_key",
            "stored_at",
        ):
            _require_text(getattr(self, name), name)
        if self.expected_size_bytes < 0 or self.verified_size_bytes < 0:
            raise ValueError("receipt byte counts cannot be negative")
        _normalize_sha256(self.expected_sha256)
        _normalize_sha256(self.verified_sha256)
        if not isinstance(self.attempt, int) or self.attempt < 1:
            raise ValueError("attempt must be a positive integer")


@dataclass(frozen=True, slots=True)
class RunContext:
    run_id: str
    source_id: str
    logical_date: str
    partition_key: str
    partition_kind: str
    run_root: Path
    source_output: Path
    started_at: str
    cutoff_at: str | None = None

    def __post_init__(self) -> None:
        for name in (
            "run_id",
            "source_id",
            "logical_date",
            "partition_key",
            "partition_kind",
            "started_at",
        ):
            _require_text(getattr(self, name), name)
        normalize_partition_key(self.partition_key)
        normalize_partition_kind(self.partition_kind)
        if self.cutoff_at is not None:
            _require_text(self.cutoff_at, "cutoff_at")


@dataclass(frozen=True, slots=True)
class RecordCandidate:
    source_record_id: str
    record_type: str
    locator: str
    source_metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self.source_record_id, "source_record_id")
        _require_text(self.record_type, "record_type")
        _require_text(self.locator, "locator")


@dataclass(frozen=True, slots=True)
class MaterializedRecord:
    record: SourceRecord
    artifact_paths: Mapping[str, Path]

    def __post_init__(self) -> None:
        expected = {artifact.logical_artifact_key for artifact in self.record.artifacts}
        actual = set(self.artifact_paths)
        if expected != actual:
            raise ValueError("artifact_paths must contain exactly every record artifact key")


@dataclass(frozen=True, slots=True)
class DiscoveryBatch:
    candidates: tuple[RecordCandidate, ...]
    next_cursor: Mapping[str, Any] | None
    exhausted: bool


@dataclass(frozen=True, slots=True)
class ConnectorDescriptor:
    source_id: str
    connector_version: str
    capabilities: frozenset[str]


@dataclass(frozen=True, slots=True)
class HealthResult:
    healthy: bool
    message: str
    checked_at: str


@dataclass(frozen=True, slots=True)
class ConnectorRunSummary:
    discovered: int = 0
    materialized: int = 0
    rejected: int = 0
    failed: int = 0


def utc_now_iso() -> str:
    return datetime.utcnow().isoformat(timespec="seconds") + "Z"
