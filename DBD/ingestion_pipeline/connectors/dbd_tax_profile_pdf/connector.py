"""Read already-generated DBD company-profile PDFs into the ingestion contract."""

from __future__ import annotations

import hashlib
import re
import shutil
import time
from pathlib import Path
from typing import Any

from core.models import (
    ConnectorDescriptor,
    ConnectorRunSummary,
    DiscoveryBatch,
    HealthResult,
    MaterializedRecord,
    RawArtifact,
    RecordCandidate,
    RunContext,
    SourceRecord,
    build_artifact_id,
    build_artifact_storage_key,
    build_record_version_id,
    utc_now_iso,
)


_TAX_ID_PDF = re.compile(r"^(?P<tax_id>\d{13})\.pdf$", re.IGNORECASE)


class DbdTaxProfilePdfConnector:
    """Discover stable, direct-child tax-ID PDFs without contacting DBD."""

    source_id = "dbd-datawarehouse"
    schema_version = "dbd-tax-profile-pdf-v1"
    record_type = "company_profile_pdf"

    def __init__(
        self,
        input_root: Path,
        *,
        minimum_file_age_seconds: float = 30,
        source_id: str = source_id,
    ) -> None:
        if minimum_file_age_seconds < 0:
            raise ValueError("minimum_file_age_seconds must be non-negative")
        self.input_root = Path(input_root).resolve()
        self.minimum_file_age_seconds = float(minimum_file_age_seconds)
        self.source_id = source_id
        self._context: RunContext | None = None
        self._discovered_count = 0
        self._materialized_count = 0

    def describe(self) -> ConnectorDescriptor:
        return ConnectorDescriptor(
            self.source_id,
            "1.0.0",
            frozenset({"filesystem", "pdf", "tax-id-filename"}),
        )

    def health_check(self) -> HealthResult:
        healthy = self.input_root.is_dir()
        message = (
            f"DBD PDF input directory found: {self.input_root}"
            if healthy
            else f"DBD PDF input directory missing: {self.input_root}"
        )
        return HealthResult(healthy, message, utc_now_iso())

    def discover(
        self, context: RunContext, cursor: dict[str, Any] | None
    ) -> DiscoveryBatch:
        if context.source_id != self.source_id:
            raise ValueError("run context source_id does not match DBD connector")
        if not self.input_root.is_dir():
            raise FileNotFoundError(f"DBD PDF input directory missing: {self.input_root}")
        self._context = context
        offset = int((cursor or {}).get("offset", 0))
        if offset < 0:
            raise ValueError("cursor offset must be non-negative")
        candidates = tuple(self._candidates()[offset:])
        self._discovered_count = len(candidates)
        next_cursor = {"offset": offset + len(candidates)} if candidates else None
        return DiscoveryBatch(candidates, next_cursor, True)

    def materialize(self, candidate: RecordCandidate, workspace: Path) -> MaterializedRecord:
        if self._context is None:
            raise RuntimeError("discover() must be called before materialize()")
        if candidate.record_type != self.record_type:
            raise ValueError("candidate record_type does not match DBD PDF connector")
        source_path = self._source_path(candidate)
        if not source_path.is_file():
            raise FileNotFoundError(f"DBD profile PDF is missing: {source_path}")
        if not self._is_stable(source_path):
            raise ValueError(f"DBD profile PDF is too recent to ingest: {source_path.name}")
        if not _is_pdf(source_path):
            raise ValueError(f"DBD profile PDF does not have a PDF signature: {source_path.name}")

        destination = Path(workspace) / candidate.source_record_id / "profile.pdf"
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, destination)
        digest = _sha256(destination)
        logical_key = "profile.pdf"
        version = build_record_version_id(
            self.source_id,
            candidate.source_record_id,
            self.schema_version,
            [(logical_key, digest)],
        )
        artifact = RawArtifact(
            artifact_id=build_artifact_id(
                self.source_id, candidate.source_record_id, version, logical_key, digest
            ),
            source_id=self.source_id,
            source_record_id=candidate.source_record_id,
            record_version_id=version,
            logical_artifact_key=logical_key,
            declared_media_type="application/pdf",
            detected_media_type="application/pdf",
            size_bytes=destination.stat().st_size,
            sha256=digest,
            storage_key=build_artifact_storage_key(
                source_id=self.source_id,
                partition_key=self._context.partition_key,
                source_record_id=candidate.source_record_id,
                record_version_id=version,
                logical_artifact_key=logical_key,
            ),
            retrieved_at=utc_now_iso(),
            original_filename=source_path.name,
        )
        record = SourceRecord(
            source_id=self.source_id,
            source_record_id=candidate.source_record_id,
            record_type=self.record_type,
            record_version_id=version,
            partition_key=self._context.partition_key,
            partition_kind=self._context.partition_kind,
            run_id=self._context.run_id,
            retrieved_at=utc_now_iso(),
            artifacts=(artifact,),
            source_metadata={
                "input_filename": source_path.name,
                "input_path": str(source_path),
                "connector_schema_version": self.schema_version,
            },
        )
        self._materialized_count += 1
        return MaterializedRecord(record, {logical_key: destination})

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary:
        return ConnectorRunSummary(
            discovered=self._discovered_count,
            materialized=self._materialized_count,
        )

    def _candidates(self) -> list[RecordCandidate]:
        return [
            RecordCandidate(
                source_record_id=match.group("tax_id"),
                record_type=self.record_type,
                locator=path.name,
                source_metadata={"input_filename": path.name},
            )
            for path in sorted(self.input_root.iterdir(), key=lambda item: item.name)
            if path.is_file()
            and (match := _TAX_ID_PDF.fullmatch(path.name)) is not None
            and self._is_stable(path)
        ]

    def _source_path(self, candidate: RecordCandidate) -> Path:
        name = Path(candidate.locator).name
        match = _TAX_ID_PDF.fullmatch(name)
        if match is None or match.group("tax_id") != candidate.source_record_id:
            raise ValueError("candidate locator does not match its tax ID")
        return self.input_root / name

    def _is_stable(self, path: Path) -> bool:
        return (time.time() - path.stat().st_mtime) >= self.minimum_file_age_seconds


def _is_pdf(path: Path) -> bool:
    with path.open("rb") as stream:
        return stream.read(5) == b"%PDF-"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
