"""Protocols for source connectors; implementations remain source-specific."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from .models import (
    ConnectorDescriptor,
    ConnectorRunSummary,
    DiscoveryBatch,
    HealthResult,
    MaterializedRecord,
    RecordCandidate,
    RunContext,
)


class SourceConnector(Protocol):
    def describe(self) -> ConnectorDescriptor: ...

    def health_check(self) -> HealthResult: ...

    def discover(
        self, context: RunContext, cursor: dict[str, Any] | None
    ) -> DiscoveryBatch: ...

    def materialize(
        self, candidate: RecordCandidate, workspace: Path
    ) -> MaterializedRecord: ...

    def finalize_run(self, context: RunContext) -> ConnectorRunSummary: ...
