"""Storage sink protocol shared by Local and MinIO backends."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from core.models import (
    HealthResult,
    RawArtifact,
    SourceRecord,
    StorageReceipt,
)


class RecordStorageResult(Protocol):
    """Structural type returned after a record commit."""

    stored: bool
    receipts: tuple[StorageReceipt, ...]


class VerificationResult(Protocol):
    """Structural type returned by backend verification."""

    valid: bool
    message: str


class StorageSink(Protocol):
    def health_check(self) -> HealthResult: ...

    def put_artifact(self, artifact: RawArtifact, source_path: Path) -> StorageReceipt: ...

    def commit_record(
        self, record: SourceRecord, receipts: list[StorageReceipt]
    ) -> RecordStorageResult: ...

    def verify_record(self, record: SourceRecord) -> VerificationResult: ...
