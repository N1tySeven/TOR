"""Validate completed V6 project directories without mutating source files."""

from __future__ import annotations

import hashlib
import json
import mimetypes
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any


DOWNLOAD_MANIFEST_NAME = "download-manifest.json"
DOWNLOAD_COMPLETE_MARKER = ".download-complete"
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_ARTIFACT_ROLES = {"source_artifact", "metadata_snapshot", "derived_view"}


class ValidationError(ValueError):
    """A source record cannot safely enter the ingestion pipeline."""

    def __init__(self, category: str, message: str):
        self.category = category
        super().__init__(message)


@dataclass(frozen=True, slots=True)
class ValidatedArtifactInput:
    logical_artifact_key: str
    path: Path
    source_artifact_id: str | None
    original_filename: str
    declared_media_type: str
    detected_media_type: str
    size_bytes: int
    sha256: str
    artifact_role: str


@dataclass(frozen=True, slots=True)
class ValidatedRecordInput:
    project_dir: Path
    source_record_id: str
    completed_at: str
    source_metadata: dict[str, Any]
    artifacts: tuple[ValidatedArtifactInput, ...]


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def safe_relative_file(project_dir: Path, relative_name: str) -> Path:
    if not isinstance(relative_name, str) or not relative_name.strip():
        raise ValidationError("manifest_invalid", "manifest path must be a non-empty string")
    candidate = Path(relative_name)
    if candidate.is_absolute() or candidate.drive:
        raise ValidationError("manifest_invalid", f"manifest path is absolute: {relative_name}")
    root = project_dir.resolve()
    resolved = (root / candidate).resolve()
    try:
        resolved.relative_to(root)
    except ValueError as exc:
        raise ValidationError(
            "manifest_invalid", f"manifest path escapes project: {relative_name}"
        ) from exc
    return resolved


def _detected_media_type(path: Path, declared: str) -> str:
    with path.open("rb") as stream:
        sample = stream.read(1024)
    if sample.startswith(b"%PDF-"):
        return "application/pdf"
    if sample.startswith(b"PK\x03\x04"):
        return "application/zip"
    stripped = sample.lstrip().lower()
    if stripped.startswith((b"<!doctype html", b"<html", b"<head", b"<?xml")):
        if "xml" in declared.lower() or path.suffix.lower() == ".xml":
            return "application/xml"
        return "text/html"
    return mimetypes.guess_type(path.name)[0] or declared or "application/octet-stream"


def _manifest_dict(project_dir: Path) -> dict[str, Any]:
    if not project_dir.is_dir():
        raise ValidationError("input_not_ready", f"project directory not found: {project_dir}")
    if not (project_dir / DOWNLOAD_COMPLETE_MARKER).is_file():
        raise ValidationError("input_not_ready", "completion marker is missing")
    manifest_path = project_dir / DOWNLOAD_MANIFEST_NAME
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        raise ValidationError("manifest_invalid", f"manifest unreadable: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValidationError("manifest_invalid", "manifest must be an object")
    return payload


def validate_completed_record(project_dir: Path) -> ValidatedRecordInput:
    """Validate every listed source artifact and return immutable inputs."""

    project_dir = project_dir.resolve()
    payload = _manifest_dict(project_dir)
    if payload.get("version") != 3:
        raise ValidationError("manifest_invalid", "raw ingestion requires download manifest version 3")
    source_record_id = payload.get("project_id")
    if not isinstance(source_record_id, str) or source_record_id != project_dir.name:
        raise ValidationError("manifest_invalid", "manifest project_id does not match directory")
    files = payload.get("files")
    if not isinstance(files, list) or not files:
        raise ValidationError("manifest_invalid", "manifest files must be a non-empty list")
    expected_files = payload.get("expected_files", [])
    if not isinstance(expected_files, list) or not all(
        isinstance(item, str) for item in expected_files
    ):
        raise ValidationError("manifest_invalid", "expected_files must be a list of strings")

    artifacts: list[ValidatedArtifactInput] = []
    recorded_paths: set[str] = set()
    for item in files:
        if not isinstance(item, dict) or not isinstance(item.get("path"), str):
            raise ValidationError("manifest_invalid", "manifest contains an invalid file entry")
        relative_name = item["path"]
        if relative_name in recorded_paths:
            raise ValidationError("manifest_invalid", f"duplicate manifest path: {relative_name}")
        recorded_paths.add(relative_name)
        path = safe_relative_file(project_dir, relative_name)
        if not path.is_file():
            raise ValidationError("artifact_missing", f"artifact is missing: {relative_name}")
        expected_bytes = item.get("bytes")
        if not isinstance(expected_bytes, int) or expected_bytes < 0:
            raise ValidationError("manifest_invalid", f"invalid bytes: {relative_name}")
        actual_bytes = path.stat().st_size
        if actual_bytes != expected_bytes:
            raise ValidationError(
                "integrity_failed",
                f"size mismatch for {relative_name}: expected {expected_bytes}, got {actual_bytes}",
            )
        expected_sha = item.get("sha256")
        if not isinstance(expected_sha, str) or not _SHA256_RE.fullmatch(expected_sha):
            raise ValidationError("manifest_invalid", f"invalid sha256: {relative_name}")
        expected_sha = expected_sha.lower()
        actual_sha = sha256_file(path)
        if actual_sha != expected_sha:
            raise ValidationError("integrity_failed", f"sha256 mismatch for {relative_name}")
        artifact_role = item.get("artifact_role")
        if artifact_role not in _ARTIFACT_ROLES:
            raise ValidationError("manifest_invalid", f"invalid artifact role for {relative_name}")
        declared = str(item.get("media_type") or item.get("content_type") or "")
        detected = _detected_media_type(path, declared)
        artifacts.append(
            ValidatedArtifactInput(
                logical_artifact_key=relative_name.replace("\\", "/"),
                path=path,
                source_artifact_id=(
                    str(item["source_file_id"])
                    if item.get("source_file_id") is not None
                    else None
                ),
                original_filename=path.name,
                declared_media_type=declared or mimetypes.guess_type(path.name)[0]
                or "application/octet-stream",
                detected_media_type=detected,
                size_bytes=actual_bytes,
                sha256=actual_sha,
                artifact_role=artifact_role,
            )
        )

    for expected in expected_files:
        if expected not in recorded_paths:
            raise ValidationError("artifact_missing", f"expected artifact is not recorded: {expected}")
        if not safe_relative_file(project_dir, expected).is_file():
            raise ValidationError("artifact_missing", f"expected artifact is missing: {expected}")

    completed_at = payload.get("completed_at")
    if not isinstance(completed_at, str) or not completed_at.strip():
        raise ValidationError("manifest_invalid", "completed_at is missing")
    source_metadata = {
        key: value
        for key, value in payload.items()
        if key not in {"files", "expected_files", "project_id"}
    }
    return ValidatedRecordInput(
        project_dir=project_dir,
        source_record_id=source_record_id,
        completed_at=completed_at,
        source_metadata=source_metadata,
        artifacts=tuple(artifacts),
    )
