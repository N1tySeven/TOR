"""Fixture connector that produces JSON, CSV, and XML raw artifacts."""

from __future__ import annotations

import hashlib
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


class FixtureConnector:
    schema_version = "fixture-v1"

    def __init__(self, records: list[RecordCandidate]):
        self.records = list(records)
        self._context: RunContext | None = None

    def describe(self) -> ConnectorDescriptor:
        return ConnectorDescriptor("fixture", "1.0.0", frozenset({"in-memory-artifacts"}))

    def health_check(self) -> HealthResult:
        return HealthResult(True, "fixture connector ready", utc_now_iso())

    def discover(self, context: RunContext, cursor: dict[str, Any] | None) -> DiscoveryBatch:
        self._context = context
        offset = int((cursor or {}).get("offset", 0))
        candidates = tuple(self.records[offset:])
        next_cursor = {"offset": offset + len(candidates)} if candidates else None
        return DiscoveryBatch(candidates, next_cursor, True)

    def materialize(self, candidate: RecordCandidate, workspace: Path) -> MaterializedRecord:
        if self._context is None:
            raise RuntimeError("discover() must be called before materialize()")
        specifications = candidate.source_metadata.get("artifacts", [])
        if not isinstance(specifications, list) or not specifications:
            raise ValueError("fixture candidate must provide artifact specifications")
        workspace = Path(workspace) / candidate.source_record_id
        artifact_specs: list[tuple[str, str, bytes]] = []
        paths: dict[str, Path] = {}
        for item in specifications:
            key = str(item["logical_artifact_key"])
            media_type = str(item.get("media_type", "application/octet-stream"))
            value = item["content"]
            content = value.encode("utf-8") if isinstance(value, str) else bytes(value)
            path = workspace / Path(key)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            paths[key] = path
            artifact_specs.append((key, media_type, content))
        version = build_record_version_id(
            "fixture",
            candidate.source_record_id,
            self.schema_version,
            [(key, hashlib.sha256(content).hexdigest()) for key, _, content in artifact_specs],
        )
        artifacts: list[RawArtifact] = []
        for key, media_type, content in artifact_specs:
            sha = hashlib.sha256(content).hexdigest()
            artifacts.append(
                RawArtifact(
                    artifact_id=build_artifact_id("fixture", candidate.source_record_id, version, key, sha),
                    source_id="fixture",
                    source_record_id=candidate.source_record_id,
                    record_version_id=version,
                    logical_artifact_key=key,
                    declared_media_type=media_type,
                    detected_media_type=media_type,
                    size_bytes=len(content),
                    sha256=sha,
                    storage_key=build_artifact_storage_key(
                        source_id="fixture",
                        partition_key=self._context.partition_key,
                        source_record_id=candidate.source_record_id,
                        record_version_id=version,
                        logical_artifact_key=key,
                    ),
                    retrieved_at=utc_now_iso(),
                )
            )
        record = SourceRecord(
            source_id="fixture",
            source_record_id=candidate.source_record_id,
            record_type=candidate.record_type,
            record_version_id=version,
            partition_key=self._context.partition_key,
            partition_kind=self._context.partition_kind,
            run_id=self._context.run_id,
            retrieved_at=utc_now_iso(),
            artifacts=tuple(artifacts),
            source_metadata={"fixture": True},
        )
        return MaterializedRecord(record, paths)

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary:
        return ConnectorRunSummary(discovered=len(self.records), materialized=len(self.records))
