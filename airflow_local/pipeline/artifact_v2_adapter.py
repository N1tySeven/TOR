"""Adapters from the existing ingestion SourceRecord into Artifact v2."""

import hashlib
from pathlib import Path

from artifact_v2 import ArtifactEntry, RecordManifest, blob_key


def from_source_record(record, paths: dict[str, Path], *, entity_refs: dict[str, str] | None = None):
    """Return (manifest, paths_by_occurrence) from a validated SourceRecord.

    `paths` is keyed by RawArtifact.logical_artifact_key. Entity references are
    optional and source-specific; the record identity always remains source scoped.
    """
    if not hasattr(record, "artifacts") or not record.artifacts:
        raise ValueError("SourceRecord must contain artifacts")
    expected = {artifact.logical_artifact_key for artifact in record.artifacts}
    if set(paths) != expected:
        raise ValueError("Path keys do not match SourceRecord artifacts")
    entries, content = [], {}
    for artifact in record.artifacts:
        path = Path(paths[artifact.logical_artifact_key])
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
                size += len(chunk)
        if size != artifact.size_bytes or digest.hexdigest() != artifact.sha256:
            raise ValueError(f"Source artifact integrity mismatch: {artifact.logical_artifact_key}")
        occurrence = artifact.artifact_id
        entries.append(ArtifactEntry(
            occurrence_id=occurrence,
            role="source_artifact",
            original_name=artifact.original_filename or path.name,
            source_locator=artifact.storage_key,
            size_bytes=size,
            sha256=digest.hexdigest(),
            blob_key=blob_key(digest.hexdigest()),
            entity_refs=entity_refs or {},
        ))
        content[occurrence] = path
    manifest = RecordManifest(
        source=record.source_id,
        partition=record.partition_key,
        record_id=record.source_record_id,
        version=record.record_version_id,
        artifacts=tuple(entries),
        metadata={
            "record_type": record.record_type,
            "partition_kind": record.partition_kind,
            "run_id": record.run_id,
            "retrieved_at": record.retrieved_at,
            "source_metadata": dict(record.source_metadata),
            "logical_artifact_keys": {artifact.artifact_id: artifact.logical_artifact_key
                                      for artifact in record.artifacts},
        },
    )
    return manifest, content
