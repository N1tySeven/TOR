"""Optional MinIO implementation of the V8 StorageSink contract."""

from __future__ import annotations

import base64
import io
import json
from dataclasses import dataclass
from pathlib import PurePosixPath
from pathlib import Path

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


class MinioStorageError(RuntimeError):
    """Base class for MinIO storage failures."""


class MinioStorageConflictError(MinioStorageError):
    """An object exists with bytes different from the requested artifact."""


@dataclass(frozen=True, slots=True)
class RecordStorageResult:
    stored: bool
    receipts: tuple[StorageReceipt, ...]
    manifest_key: str


@dataclass(frozen=True, slots=True)
class VerificationResult:
    valid: bool
    message: str


class MinioStorageSink:
    backend_name = "minio"

    def __init__(self, client, bucket: str):
        self.client = client
        self.bucket = bucket

    def health_check(self) -> HealthResult:
        try:
            exists = self.client.bucket_exists(self.bucket)
            if not exists:
                self.client.make_bucket(self.bucket)
            return HealthResult(True, "MinIO bucket is available", utc_now_iso())
        except Exception as exc:
            return HealthResult(False, f"MinIO unavailable: {exc}", utc_now_iso())

    @staticmethod
    def _stat_sha256(stat) -> str | None:
        metadata = getattr(stat, "metadata", {}) or {}
        for key, value in metadata.items():
            normalized = str(key).lower().replace("x-amz-meta-", "")
            if normalized == "sha256":
                return str(value).lower()
        return None

    def _stat_if_exists(self, key: str):
        try:
            return self.client.stat_object(self.bucket, key)
        except Exception as exc:
            if getattr(exc, "status_code", None) == 404 or str(getattr(exc, "code", "")) in {
                "NoSuchKey",
                "NoSuchBucket",
                "NotFound",
            }:
                return None
            raise MinioStorageError(f"cannot inspect object {key}: {exc}") from exc

    def _receipt(self, artifact: RawArtifact, key: str, status: StorageStatus, attempt: int) -> StorageReceipt:
        stat = self._stat_if_exists(key)
        if stat is None:
            verified_size = 0
            verified_sha = "0" * 64
        else:
            verified_size = int(getattr(stat, "size", 0))
            verified_sha = self._stat_sha256(stat) or "0" * 64
        return StorageReceipt(
            artifact_id=artifact.artifact_id,
            storage_backend=self.backend_name,
            storage_key=key,
            stored_at=utc_now_iso(),
            expected_size_bytes=artifact.size_bytes,
            verified_size_bytes=verified_size,
            expected_sha256=artifact.sha256,
            verified_sha256=verified_sha,
            status=status,
            attempt=attempt,
        )

    def put_artifact(self, artifact: RawArtifact, source_path: Path) -> StorageReceipt:
        source_path = Path(source_path)
        if not source_path.is_file():
            raise MinioStorageError(f"source artifact is missing: {source_path}")
        if source_path.stat().st_size != artifact.size_bytes or sha256_file(source_path) != artifact.sha256:
            raise MinioStorageError(f"source artifact failed size/hash check: {source_path}")
        existing = self._stat_if_exists(artifact.storage_key)
        if existing is not None:
            if (
                int(getattr(existing, "size", -1)) == artifact.size_bytes
                and self._stat_sha256(existing) == artifact.sha256
            ):
                return self._receipt(artifact, artifact.storage_key, StorageStatus.ALREADY_STORED, 1)
            raise MinioStorageConflictError(f"conflicting object exists: {artifact.storage_key}")
        try:
            with source_path.open("rb") as stream:
                self.client.put_object(
                    self.bucket,
                    artifact.storage_key,
                    stream,
                    length=artifact.size_bytes,
                    content_type=artifact.detected_media_type,
                    metadata={
                        "sha256": artifact.sha256,
                        "source-id": artifact.source_id,
                        "source-record-id": artifact.source_record_id,
                        "record-version-id": artifact.record_version_id,
                        "artifact-id": artifact.artifact_id,
                        "logical-artifact-key-b64": base64.urlsafe_b64encode(
                            artifact.logical_artifact_key.encode("utf-8")
                        ).decode("ascii"),
                        # S3-compatible metadata values are restricted to ASCII. The
                        # canonical Unicode filename remains in record-manifest.json;
                        # this reversible UTF-8 form keeps object metadata safe too.
                        "original-filename-b64": base64.urlsafe_b64encode(
                            (artifact.original_filename or "").encode("utf-8")
                        ).decode("ascii"),
                    },
                )
        except Exception as exc:
            raise MinioStorageError(f"upload failed for {artifact.storage_key}: {exc}") from exc
        verified = self._stat_if_exists(artifact.storage_key)
        if verified is None or int(getattr(verified, "size", -1)) != artifact.size_bytes or self._stat_sha256(verified) != artifact.sha256:
            raise MinioStorageError(f"uploaded object verification failed: {artifact.storage_key}")
        return self._receipt(artifact, artifact.storage_key, StorageStatus.STORED, 1)

    @staticmethod
    def _record_prefix(key: str) -> str:
        parts = PurePosixPath(key.replace("\\", "/")).parts
        try:
            index = parts.index("artifacts")
        except ValueError as exc:
            raise MinioStorageError("artifact key must contain an artifacts directory") from exc
        if index == 0:
            raise MinioStorageError("artifact key must contain a record prefix")
        return "/".join(parts[:index])

    def _put_bytes(self, key: str, payload: bytes, content_type: str) -> None:
        self.client.put_object(
            self.bucket,
            key,
            io.BytesIO(payload),
            length=len(payload),
            content_type=content_type,
        )

    def commit_record(self, record: SourceRecord, receipts: list[StorageReceipt]) -> RecordStorageResult:
        expected = {artifact.artifact_id for artifact in record.artifacts}
        actual = {receipt.artifact_id for receipt in receipts}
        if expected != actual:
            raise MinioStorageError("receipts must contain every record artifact exactly once")
        prefix = self._record_prefix(record.artifacts[0].storage_key)
        manifest_key = f"{prefix}/{RECORD_MANIFEST_NAME}"
        marker_key = f"{prefix}/{STORED_MARKER_NAME}"
        if self._stat_if_exists(marker_key) is not None:
            verification = self.verify_record(record)
            if not verification.valid:
                raise MinioStorageConflictError(verification.message)
            return RecordStorageResult(True, tuple(receipts), manifest_key)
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
                    "storage_key": receipt.storage_key,
                    "storage_status": receipt.status.value,
                }
                for artifact, receipt in sorted(
                    zip(record.artifacts, receipts), key=lambda pair: pair[0].logical_artifact_key
                )
            ],
        }
        self._put_bytes(
            manifest_key,
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8"),
            "application/json",
        )
        self._put_bytes(marker_key, (utc_now_iso() + "\n").encode("utf-8"), "text/plain")
        return RecordStorageResult(True, tuple(receipts), manifest_key)

    def verify_record(self, record: SourceRecord) -> VerificationResult:
        prefix = self._record_prefix(record.artifacts[0].storage_key)
        marker_key = f"{prefix}/{STORED_MARKER_NAME}"
        manifest_key = f"{prefix}/{RECORD_MANIFEST_NAME}"
        if self._stat_if_exists(marker_key) is None:
            return VerificationResult(False, "record marker is missing")
        try:
            response = self.client.get_object(self.bucket, manifest_key)
            try:
                payload = json.loads(response.read().decode("utf-8"))
            finally:
                response.close()
                response.release_conn()
        except Exception as exc:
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
                return VerificationResult(False, f"artifact missing from manifest: {artifact.logical_artifact_key}")
            stat = self._stat_if_exists(str(item.get("storage_key", "")))
            if stat is None or int(getattr(stat, "size", -1)) != artifact.size_bytes or self._stat_sha256(stat) != artifact.sha256:
                return VerificationResult(False, f"stored artifact mismatch: {artifact.logical_artifact_key}")
        return VerificationResult(True, "record verified")
