"""Map fresh V6 e-GP raw output into V8 common ingestion objects."""

from __future__ import annotations

import json
import re
from pathlib import Path, PurePosixPath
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
)
from core.validation import ValidatedRecordInput, validate_completed_record


_SAFE_PART = re.compile(r"[^\w.\-ก-๙]+", re.UNICODE)


def _safe_key(value: str) -> str:
    parts = PurePosixPath(value.replace("\\", "/")).parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise ValueError(f"invalid artifact key: {value}")
    return "/".join(_SAFE_PART.sub("_", part).strip(" .") or "file" for part in parts)


class EGPOutputConnector:
    """Read only completed project directories exposed by V6."""

    schema_version = "egp-v6-manifest-v3"

    def __init__(self, input_root: Path, source_id: str = "egp"):
        self.input_root = Path(input_root).resolve()
        self.source_id = source_id
        self._active_context: RunContext | None = None

    def describe(self) -> ConnectorDescriptor:
        return ConnectorDescriptor(
            source_id=self.source_id,
            connector_version="1.0.0",
            capabilities=frozenset({"completed-output-scan", "raw-artifact-manifest"}),
        )

    def health_check(self) -> HealthResult:
        if self.input_root.is_dir():
            return HealthResult(True, "e-GP output root is readable", _timestamp())
        return HealthResult(False, f"e-GP output root is missing: {self.input_root}", _timestamp())

    def discover(
        self, context: RunContext, cursor: dict[str, Any] | None
    ) -> DiscoveryBatch:
        self._active_context = context
        last_locator = str((cursor or {}).get("last_locator", ""))
        candidates: list[RecordCandidate] = []
        for project_dir in sorted(self.input_root.iterdir(), key=lambda path: path.name):
            if not project_dir.is_dir() or project_dir.name == ".partial":
                continue
            if not (project_dir / ".download-complete").is_file():
                continue
            locator = str(project_dir)
            if last_locator and project_dir.name <= Path(last_locator).name:
                continue
            candidates.append(
                RecordCandidate(
                    source_record_id=project_dir.name,
                    record_type="procurement_project",
                    locator=locator,
                    source_metadata={"logical_date": context.logical_date},
                )
            )
        next_cursor = None
        if candidates:
            next_cursor = {"last_locator": candidates[-1].locator}
        return DiscoveryBatch(
            candidates=tuple(candidates),
            next_cursor=next_cursor,
            exhausted=True,
        )

    def materialize(self, candidate: RecordCandidate, workspace: Path) -> MaterializedRecord:
        context = self._active_context
        if context is None:
            raise RuntimeError("discover() must be called before materialize()")
        validated = validate_completed_record(Path(candidate.locator))
        source_inputs = [
            artifact for artifact in validated.artifacts if artifact.artifact_role == "source_artifact"
        ]
        if not source_inputs:
            raise ValueError(f"project has no original source artifacts: {validated.source_record_id}")
        upload_inputs = [
            artifact
            for artifact in validated.artifacts
            if artifact.artifact_role in {"source_artifact", "derived_view"}
        ]
        snapshot_inputs = [
            artifact for artifact in validated.artifacts if artifact.artifact_role == "metadata_snapshot"
        ]
        project_snapshot, project_snapshot_sha256 = self._project_snapshot(snapshot_inputs)
        artifacts = self._build_artifacts(upload_inputs, validated)
        record_version_id = build_record_version_id(
            self.source_id,
            validated.source_record_id,
            self.schema_version,
            [(artifact.logical_artifact_key, artifact.sha256) for artifact in artifacts]
            + [("metadata/project_info.json", project_snapshot_sha256)],
        )
        final_artifacts: list[RawArtifact] = []
        artifact_paths: dict[str, Path] = {}
        for artifact_input, artifact in zip(upload_inputs, artifacts):
            artifact_id = build_artifact_id(
                self.source_id,
                validated.source_record_id,
                record_version_id,
                artifact.logical_artifact_key,
                artifact.sha256,
            )
            storage_key = build_artifact_storage_key(
                source_id=self.source_id,
                partition_key=context.partition_key,
                source_record_id=validated.source_record_id,
                record_version_id=record_version_id,
                logical_artifact_key=_safe_key(artifact.logical_artifact_key),
            )
            final = RawArtifact(
                artifact_id=artifact_id,
                source_id=self.source_id,
                source_record_id=validated.source_record_id,
                record_version_id=record_version_id,
                logical_artifact_key=artifact.logical_artifact_key,
                declared_media_type=artifact.declared_media_type,
                detected_media_type=artifact.detected_media_type,
                size_bytes=artifact.size_bytes,
                sha256=artifact.sha256,
                storage_key=storage_key,
                retrieved_at=validated.completed_at,
                source_artifact_id=artifact.source_artifact_id,
                original_filename=artifact.original_filename,
            )
            final_artifacts.append(final)
            artifact_paths[final.logical_artifact_key] = artifact_input.path
        record = SourceRecord(
            source_id=self.source_id,
            source_record_id=validated.source_record_id,
            record_type=candidate.record_type,
            record_version_id=record_version_id,
            partition_key=context.partition_key,
            partition_kind=context.partition_kind,
            run_id=context.run_id,
            retrieved_at=validated.completed_at,
            artifacts=tuple(final_artifacts),
            source_metadata={
                **validated.source_metadata,
                **candidate.source_metadata,
                "project_source_snapshot": project_snapshot,
                "project_source_snapshot_sha256": project_snapshot_sha256,
            },
        )
        return MaterializedRecord(record=record, artifact_paths=artifact_paths)

    @staticmethod
    def _project_snapshot(snapshot_inputs) -> tuple[dict[str, Any], str]:
        if len(snapshot_inputs) != 1 or snapshot_inputs[0].logical_artifact_key != "project_info.json":
            raise ValueError("project must contain exactly one project_info.json metadata snapshot")
        snapshot = snapshot_inputs[0]
        if snapshot.detected_media_type != "application/json":
            raise ValueError("project_info.json metadata snapshot must be JSON")
        try:
            payload = json.loads(snapshot.path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("project_info.json metadata snapshot is unreadable") from exc
        if not isinstance(payload, dict) or not all(
            isinstance(payload.get(key), dict) for key in ("project", "procurement", "green_book")
        ):
            raise ValueError("project_info.json metadata snapshot is incomplete")
        return payload, snapshot.sha256

    def _build_artifacts(
        self,
        artifact_inputs: list,
        validated: ValidatedRecordInput,
    ) -> list[RawArtifact]:
        return [
            RawArtifact(
                artifact_id="pending",
                source_id=self.source_id,
                source_record_id=validated.source_record_id,
                record_version_id="pending",
                logical_artifact_key=item.logical_artifact_key,
                declared_media_type=item.declared_media_type,
                detected_media_type=item.detected_media_type,
                size_bytes=item.size_bytes,
                sha256=item.sha256,
                storage_key="pending",
                retrieved_at=validated.completed_at,
                source_artifact_id=item.source_artifact_id,
                original_filename=item.original_filename,
            )
            for item in artifact_inputs
        ]

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary:
        return ConnectorRunSummary()


def _timestamp() -> str:
    from core.models import utc_now_iso

    return utc_now_iso()
