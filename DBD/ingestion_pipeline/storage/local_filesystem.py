"""Immutable local filesystem implementation of the V8 StorageSink contract."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from core.models import (
    HealthResult,
    RawArtifact,
    SourceRecord,
    StorageReceipt,
    StorageStatus,
    utc_now_iso,
)
from core.validation import sha256_file


RECORD_MANIFEST_NAME = "record-manifest.json"
STORED_MARKER_NAME = "_STORED"


class StorageError(RuntimeError):
    """Base class for local storage failures."""


class StorageConflictError(StorageError):
    """A committed key exists with bytes different from the source artifact."""


@dataclass(frozen=True, slots=True)
class RecordStorageResult:
    stored: bool
    receipts: tuple[StorageReceipt, ...]
    manifest_path: Path


@dataclass(frozen=True, slots=True)
class VerificationResult:
    valid: bool
    message: str


class LocalFilesystemSink:
    backend_name = "local"

    def __init__(self, root: Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    def health_check(self) -> HealthResult:
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            probe = self.root / ".v8-health-check"
            probe.write_bytes(b"ok")
            probe.unlink()
            return HealthResult(True, "local storage writable", utc_now_iso())
        except OSError as exc:
            return HealthResult(False, f"local storage unavailable: {exc}", utc_now_iso())

    def _safe_destination(self, storage_key: str) -> Path:
        if not isinstance(storage_key, str) or not storage_key.strip():
            raise StorageError("storage key must be non-empty")
        normalized = storage_key.replace("\\", "/")
        candidate = PurePosixPath(normalized)
        if candidate.is_absolute() or any(part == ".." for part in candidate.parts):
            raise StorageError(f"storage key escapes root: {storage_key}")
        destination = (self.root / Path(*candidate.parts)).resolve()
        try:
            destination.relative_to(self.root)
        except ValueError as exc:
            raise StorageError(f"storage key escapes root: {storage_key}") from exc
        return destination

    @staticmethod
    def _same_bytes(path: Path, artifact: RawArtifact) -> bool:
        return (
            path.is_file()
            and path.stat().st_size == artifact.size_bytes
            and sha256_file(path) == artifact.sha256
        )

    @staticmethod
    def _content_key(sha256: str) -> str:
        digest = str(sha256).lower()
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            raise StorageError("artifact SHA-256 is invalid")
        return f"raw/_blobs/sha256/{digest[:2]}/{digest}"

    def _receipt(
        self, artifact: RawArtifact, destination: Path, status: StorageStatus, attempt: int
    ) -> StorageReceipt:
        verified_size = destination.stat().st_size if destination.is_file() else 0
        verified_sha = sha256_file(destination) if destination.is_file() else "0" * 64
        return StorageReceipt(
            artifact_id=artifact.artifact_id,
            storage_backend=self.backend_name,
            storage_key=destination.relative_to(self.root).as_posix(),
            stored_at=utc_now_iso(),
            expected_size_bytes=artifact.size_bytes,
            verified_size_bytes=verified_size,
            expected_sha256=artifact.sha256,
            verified_sha256=verified_sha,
            status=status,
            attempt=attempt,
        )

    def put_artifact(self, artifact: RawArtifact, source_path: Path) -> StorageReceipt:
        source_path = Path(source_path).resolve()
        if not source_path.is_file():
            raise StorageError(f"source artifact is missing: {source_path}")
        if not self._same_bytes(source_path, artifact):
            raise StorageError(f"source artifact failed size/hash check: {source_path}")
        # Keep the logical key on the record; physical bytes are shared by
        # exact SHA-256 across daily observations.
        destination = self._safe_destination(self._content_key(artifact.sha256))
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if self._same_bytes(destination, artifact):
                return self._receipt(artifact, destination, StorageStatus.ALREADY_STORED, 1)
            raise StorageConflictError(f"conflicting object exists: {destination}")

        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "wb") as output, source_path.open("rb") as source:
                shutil.copyfileobj(source, output, length=1024 * 1024)
                output.flush()
                os.fsync(output.fileno())
            if not self._same_bytes(temporary, artifact):
                raise StorageError(f"temporary artifact failed verification: {source_path}")
            try:
                os.link(temporary, destination)
            except FileExistsError:
                if not self._same_bytes(destination, artifact):
                    raise StorageConflictError(f"conflicting object exists: {destination}")
                return self._receipt(artifact, destination, StorageStatus.ALREADY_STORED, 1)
            return self._receipt(artifact, destination, StorageStatus.STORED, 1)
        finally:
            temporary.unlink(missing_ok=True)

    @staticmethod
    def _record_root_from_key(storage_key: str) -> PurePosixPath:
        parts = PurePosixPath(storage_key.replace("\\", "/")).parts
        try:
            artifact_index = parts.index("artifacts")
        except ValueError as exc:
            raise StorageError("artifact storage key must contain an artifacts directory") from exc
        if artifact_index == 0:
            raise StorageError("artifact storage key must include a record prefix")
        return PurePosixPath(*parts[:artifact_index])

    def commit_record(
        self, record: SourceRecord, receipts: list[StorageReceipt]
    ) -> RecordStorageResult:
        expected_ids = {artifact.artifact_id for artifact in record.artifacts}
        receipt_ids = {receipt.artifact_id for receipt in receipts}
        if expected_ids != receipt_ids:
            raise StorageError("receipts must contain every record artifact exactly once")
        if any(receipt.status == StorageStatus.STORAGE_CONFLICT for receipt in receipts):
            raise StorageConflictError("record contains a conflicting artifact")
        record_root = self._safe_destination(
            self._record_root_from_key(record.artifacts[0].storage_key).as_posix()
        )
        manifest_path = record_root / RECORD_MANIFEST_NAME
        marker_path = record_root / STORED_MARKER_NAME
        if marker_path.is_file():
            verification = self.verify_record(record)
            if not verification.valid:
                raise StorageConflictError(verification.message)
            return RecordStorageResult(True, tuple(receipts), manifest_path)
        record_root.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 3,
            "source_id": record.source_id,
            "source_record_id": record.source_record_id,
            "record_type": record.record_type,
            "record_version_id": record.record_version_id,
            "partition_key": record.partition_key,
            "partition_kind": record.partition_kind,
            "run_id": record.run_id,
            "retrieved_at": record.retrieved_at,
            "source_metadata": dict(record.source_metadata),
            "artifacts": [
                {
                    "artifact_id": artifact.artifact_id,
                    "logical_artifact_key": artifact.logical_artifact_key,
                    "source_artifact_id": artifact.source_artifact_id,
                    "original_filename": artifact.original_filename,
                    "declared_media_type": artifact.declared_media_type,
                    "detected_media_type": artifact.detected_media_type,
                    "size_bytes": artifact.size_bytes,
                    "sha256": artifact.sha256,
                    "logical_storage_key": artifact.storage_key,
                    "storage_key": receipt.storage_key,
                    "storage_status": receipt.status.value,
                }
                for artifact, receipt in sorted(
                    zip(record.artifacts, receipts), key=lambda pair: pair[0].logical_artifact_key
                )
            ],
        }
        temporary_manifest = manifest_path.with_suffix(".json.tmp")
        temporary_manifest.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8"
        )
        temporary_manifest.replace(manifest_path)
        temporary_marker = marker_path.with_suffix(".tmp")
        temporary_marker.write_text(utc_now_iso() + "\n", encoding="utf-8")
        temporary_marker.replace(marker_path)
        return RecordStorageResult(True, tuple(receipts), manifest_path)

    def verify_record(self, record: SourceRecord) -> VerificationResult:
        record_root = self._safe_destination(
            self._record_root_from_key(record.artifacts[0].storage_key).as_posix()
        )
        marker = record_root / STORED_MARKER_NAME
        manifest = record_root / RECORD_MANIFEST_NAME
        if not marker.is_file() or not manifest.is_file():
            return VerificationResult(False, "record commit marker or manifest is missing")
        try:
            payload = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            return VerificationResult(False, f"record manifest unreadable: {exc}")
        if payload.get("version") != 3:
            return VerificationResult(False, "record manifest is not version 3")
        for field_name, expected in (
            ("source_id", record.source_id),
            ("source_record_id", record.source_record_id),
            ("record_version_id", record.record_version_id),
            ("partition_key", record.partition_key),
            ("partition_kind", record.partition_kind),
        ):
            if payload.get(field_name) != expected:
                return VerificationResult(False, f"record manifest identity mismatch: {field_name}")
        by_key = {item.get("logical_artifact_key"): item for item in payload.get("artifacts", [])}
        for artifact in record.artifacts:
            item = by_key.get(artifact.logical_artifact_key)
            if item is None:
                return VerificationResult(False, f"artifact missing from record manifest: {artifact.logical_artifact_key}")
            destination = self._safe_destination(str(item.get("storage_key", "")))
            if not self._same_bytes(destination, artifact):
                return VerificationResult(False, f"stored artifact mismatch: {artifact.logical_artifact_key}")
        return VerificationResult(True, "record verified")
