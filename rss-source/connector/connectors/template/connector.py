"""Working connector template for file/API adapters.

Replace ``discover`` and the source-reading part of ``materialize`` when adding
a real source. The returned objects and storage contract should remain unchanged.
"""

from __future__ import annotations

import hashlib
import json
import shutil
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


class TemplateConnector:
    """Ingest records described by ``records.json`` under ``input_root``.

    The format is intentionally simple so a connector can be tested before its
    source client is implemented::

        {"source_record_id": "A-1", "record_type": "example",
         "source_metadata": {"status": "ready"},
         "artifacts": [{"path": "A-1/file.pdf", "media_type": "application/pdf"}]}
    """

    schema_version = "template-v1"

    def __init__(self, input_root: Path, source_id: str = "example"):
        self.input_root = Path(input_root).resolve()
        self.source_id = source_id
        self._context: RunContext | None = None
        self._records: list[dict[str, Any]] = []

    def describe(self) -> ConnectorDescriptor:
        return ConnectorDescriptor(self.source_id, "0.1.0", frozenset({"records-json"}))

    def health_check(self) -> HealthResult:
        path = self.input_root / "records.json"
        return HealthResult(path.is_file(), f"records.json {'found' if path.is_file() else 'missing'}", utc_now_iso())

    def discover(self, context: RunContext, cursor: dict[str, Any] | None) -> DiscoveryBatch:
        self._context = context
        records_path = self.input_root / "records.json"
        payload = json.loads(records_path.read_text(encoding="utf-8"))
        if not isinstance(payload, list):
            raise ValueError("records.json must contain a JSON array")
        self._records = [item for item in payload if isinstance(item, dict)]
        offset = int((cursor or {}).get("offset", 0))
        candidates = tuple(
            RecordCandidate(
                source_record_id=str(item["source_record_id"]),
                record_type=str(item.get("record_type", "source_record")),
                locator=str(index),
                source_metadata=dict(item.get("source_metadata") or {}),
            )
            for index, item in enumerate(self._records[offset:], start=offset)
        )
        next_cursor = {"offset": offset + len(candidates)} if candidates else None
        return DiscoveryBatch(candidates, next_cursor, True)

    def materialize(self, candidate: RecordCandidate, workspace: Path) -> MaterializedRecord:
        if self._context is None:
            raise RuntimeError("discover() must be called before materialize()")
        item = self._records[int(candidate.locator)]
        specifications = item.get("artifacts")
        if not isinstance(specifications, list) or not specifications:
            raise ValueError(f"record {candidate.source_record_id} has no artifacts")
        record_workspace = Path(workspace) / candidate.source_record_id
        artifact_paths: dict[str, Path] = {}
        descriptors: list[tuple[str, str, str]] = []
        for specification in specifications:
            relative = Path(str(specification["path"]))
            source_path = (self.input_root / relative).resolve()
            if self.input_root not in source_path.parents or not source_path.is_file():
                raise ValueError(f"artifact is outside input_root or missing: {relative}")
            logical_key = str(specification.get("logical_artifact_key") or relative.as_posix())
            destination = record_workspace / logical_key
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source_path, destination)
            digest = _sha256(destination)
            media_type = str(specification.get("media_type", "application/octet-stream"))
            artifact_paths[logical_key] = destination
            descriptors.append((logical_key, media_type, digest))
        version = build_record_version_id(self.source_id, candidate.source_record_id, self.schema_version, [(key, digest) for key, _, digest in descriptors])
        artifacts = tuple(
            RawArtifact(
                artifact_id=build_artifact_id(self.source_id, candidate.source_record_id, version, key, digest),
                source_id=self.source_id,
                source_record_id=candidate.source_record_id,
                record_version_id=version,
                logical_artifact_key=key,
                declared_media_type=media_type,
                detected_media_type=media_type,
                size_bytes=artifact_paths[key].stat().st_size,
                sha256=digest,
                storage_key=build_artifact_storage_key(
                    source_id=self.source_id,
                    partition_key=self._context.partition_key,
                    source_record_id=candidate.source_record_id,
                    record_version_id=version,
                    logical_artifact_key=key,
                ),
                retrieved_at=utc_now_iso(),
                original_filename=Path(key).name,
            )
            for key, media_type, digest in descriptors
        )
        record = SourceRecord(
            source_id=self.source_id,
            source_record_id=candidate.source_record_id,
            record_type=candidate.record_type,
            record_version_id=version,
            partition_key=self._context.partition_key,
            partition_kind=self._context.partition_kind,
            run_id=self._context.run_id,
            retrieved_at=utc_now_iso(),
            artifacts=artifacts,
            source_metadata=dict(item.get("source_metadata") or {}),
        )
        return MaterializedRecord(record, artifact_paths)

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary:
        return ConnectorRunSummary(discovered=len(self._records), materialized=len(self._records))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
