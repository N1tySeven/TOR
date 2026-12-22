"""Compatibility adapter for the legacy V6 folder/state.json output format."""

from __future__ import annotations

import json
import mimetypes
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
from core.validation import _detected_media_type, sha256_file


class EGPLegacyStateConnector:
    """Ingest only project IDs recorded as completed in a legacy state file."""

    schema_version = "egp-v6-legacy-state-v1"

    def __init__(self, input_root: Path, state_file: Path | None = None, source_id: str = "egp"):
        self.input_root = Path(input_root).resolve()
        self.state_file = (Path(state_file) if state_file else self.input_root / "state.json").resolve()
        self.source_id = source_id
        self._active_context: RunContext | None = None
        self._state: dict[str, Any] = {}

    def describe(self) -> ConnectorDescriptor:
        return ConnectorDescriptor(self.source_id, "1.0.0", frozenset({"legacy-state-allowlist", "raw-artifact-manifest"}))

    def health_check(self) -> HealthResult:
        if not self.input_root.is_dir():
            return HealthResult(False, f"e-GP output root is missing: {self.input_root}", utc_now_iso())
        if not self.state_file.is_file():
            return HealthResult(False, f"legacy state file is missing: {self.state_file}", utc_now_iso())
        return HealthResult(True, "legacy e-GP output and state file are readable", utc_now_iso())

    def _completed_ids(self) -> list[str]:
        try:
            payload = json.loads(self.state_file.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"cannot read legacy state file: {exc}") from exc
        if not isinstance(payload, dict) or not isinstance(payload.get("completed_project_ids"), list):
            raise ValueError("legacy state must contain completed_project_ids list")
        self._state = payload
        return sorted({str(value) for value in payload["completed_project_ids"] if str(value).strip()})

    def discover(self, context: RunContext, cursor: dict[str, Any] | None) -> DiscoveryBatch:
        self._active_context = context
        last_id = str((cursor or {}).get("last_project_id", ""))
        candidates = tuple(
            RecordCandidate(
                source_record_id=project_id,
                record_type="procurement_project",
                locator=str(self.input_root / project_id),
                source_metadata={"completion_evidence": str(self.state_file)},
            )
            for project_id in self._completed_ids()
            if (not last_id or project_id > last_id) and (self.input_root / project_id).is_dir()
        )
        next_cursor = {"last_project_id": candidates[-1].source_record_id} if candidates else None
        return DiscoveryBatch(candidates, next_cursor, True)

    def materialize(self, candidate: RecordCandidate, workspace: Path) -> MaterializedRecord:
        context = self._active_context
        if context is None:
            raise RuntimeError("discover() must be called before materialize()")
        project_dir = Path(candidate.locator).resolve()
        if not project_dir.is_dir() or project_dir.parent != self.input_root:
            raise ValueError(f"legacy project directory is invalid: {project_dir}")
        files = [path for path in sorted(project_dir.rglob("*")) if path.is_file() and not path.is_symlink()]
        if not files:
            raise ValueError(f"legacy project has no regular files: {project_dir.name}")
        relative_files = [(path.relative_to(project_dir).as_posix(), path) for path in files]
        version = build_record_version_id(self.source_id, project_dir.name, self.schema_version, [(key, sha256_file(path)) for key, path in relative_files])
        retrieved_at = str(self._state.get("updated_at") or utc_now_iso())
        artifacts: list[RawArtifact] = []
        artifact_paths: dict[str, Path] = {}
        for logical_key, path in relative_files:
            sha = sha256_file(path)
            declared = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            artifact_id = build_artifact_id(self.source_id, project_dir.name, version, logical_key, sha)
            artifacts.append(RawArtifact(
                artifact_id=artifact_id, source_id=self.source_id, source_record_id=project_dir.name,
                record_version_id=version, logical_artifact_key=logical_key,
                declared_media_type=declared, detected_media_type=_detected_media_type(path, declared),
                size_bytes=path.stat().st_size, sha256=sha,
                storage_key=build_artifact_storage_key(
                    source_id=self.source_id,
                    partition_key=context.partition_key,
                    source_record_id=project_dir.name,
                    record_version_id=version,
                    logical_artifact_key=logical_key,
                ),
                retrieved_at=retrieved_at, original_filename=path.name,
            ))
            artifact_paths[logical_key] = path
        record = SourceRecord(
            source_id=self.source_id, source_record_id=project_dir.name, record_type=candidate.record_type,
            record_version_id=version, partition_key=context.partition_key,
            partition_kind=context.partition_kind, run_id=context.run_id, retrieved_at=retrieved_at,
            artifacts=tuple(artifacts), source_metadata={"completion_evidence": str(self.state_file), "legacy_state_updated_at": self._state.get("updated_at")},
        )
        return MaterializedRecord(record, artifact_paths)

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary:
        return ConnectorRunSummary(discovered=len(self._completed_ids()))
