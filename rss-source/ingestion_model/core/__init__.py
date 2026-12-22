"""Source-neutral ingestion contracts for the V8 experiment."""

from .models import (
    ArtifactState,
    ConnectorDescriptor,
    ConnectorRunSummary,
    DiscoveryBatch,
    HealthResult,
    MaterializedRecord,
    RawArtifact,
    RecordCandidate,
    RecordState,
    RunContext,
    RunStatus,
    SourceRecord,
    StorageReceipt,
    StorageStatus,
    build_artifact_id,
    build_record_version_id,
)
from .ingestion import IngestionOrchestrator, RecordStorageResult, RunSummary

__all__ = [
    "ArtifactState",
    "ConnectorDescriptor",
    "ConnectorRunSummary",
    "DiscoveryBatch",
    "HealthResult",
    "MaterializedRecord",
    "RawArtifact",
    "RecordCandidate",
    "RecordState",
    "RunContext",
    "RunStatus",
    "SourceRecord",
    "StorageReceipt",
    "StorageStatus",
    "build_artifact_id",
    "build_record_version_id",
    "IngestionOrchestrator",
    "RecordStorageResult",
    "RunSummary",
]
