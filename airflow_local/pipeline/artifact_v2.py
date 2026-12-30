"""Portable artifact identity and manifest contract, independent of S3 client."""

from dataclasses import asdict, dataclass, field
import json
import re


_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_SEGMENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _segment(value: str, label: str) -> str:
    if not isinstance(value, str) or not _SEGMENT.fullmatch(value) or value in {".", ".."}:
        raise ValueError(f"Invalid {label}")
    return value


def _filename(value: str) -> str:
    if (not isinstance(value, str) or not value or value in {".", ".."}
            or any(c in value for c in ("/", "\\", "\x00"))
            or any(ord(c) < 32 for c in value)):
        raise ValueError("Invalid original_name")
    return value


def blob_key(sha256: str) -> str:
    if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
        raise ValueError("sha256 must be 64 lowercase hexadecimal characters")
    return f"blobs/sha256/{sha256[:2]}/{sha256}"


def record_key(source: str, partition: str, record_id: str, version: str) -> str:
    parts = [_segment(v, n) for v, n in ((source, "source"), (partition, "partition"),
                                            (record_id, "record_id"), (version, "version"))]
    return "records/" + "/".join(parts) + "/manifest.json"


@dataclass(frozen=True)
class ArtifactEntry:
    occurrence_id: str
    role: str
    original_name: str
    source_locator: str
    size_bytes: int
    sha256: str
    blob_key: str
    entity_refs: dict[str, str] = field(default_factory=dict)

    def __post_init__(self):
        for name in ("occurrence_id", "role"):
            _segment(getattr(self, name), name)
        _filename(self.original_name)
        if not isinstance(self.source_locator, str) or not self.source_locator:
            raise ValueError("source_locator must be a non-empty string")
        if not isinstance(self.size_bytes, int) or isinstance(self.size_bytes, bool) or self.size_bytes < 0:
            raise ValueError("size_bytes must be a non-negative integer")
        expected = blob_key(self.sha256)
        if self.blob_key != expected:
            raise ValueError("blob_key does not match sha256")
        if not isinstance(self.entity_refs, dict) or any(
            not isinstance(k, str) or not isinstance(v, str) or not k or not v
            for k, v in self.entity_refs.items()
        ):
            raise ValueError("entity_refs must map non-empty string identifiers")


@dataclass(frozen=True)
class RecordManifest:
    source: str
    partition: str
    record_id: str
    version: str
    artifacts: tuple[ArtifactEntry, ...]
    schema_version: str = "2.0"
    metadata: dict = field(default_factory=dict)

    def __post_init__(self):
        record_key(self.source, self.partition, self.record_id, self.version)
        if self.schema_version != "2.0":
            raise ValueError("Unsupported schema_version")
        if not isinstance(self.artifacts, tuple) or any(not isinstance(x, ArtifactEntry) for x in self.artifacts):
            raise ValueError("artifacts must be a tuple of ArtifactEntry")
        ids = [x.occurrence_id for x in self.artifacts]
        if len(ids) != len(set(ids)):
            raise ValueError("occurrence_id values must be unique within a record")
        try:
            json.dumps(self.metadata, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValueError("metadata must contain JSON-compatible values") from exc

    def to_dict(self) -> dict:
        result = asdict(self)
        result["artifacts"] = [asdict(x) for x in self.artifacts]
        return result
