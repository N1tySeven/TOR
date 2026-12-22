"""CLI entry point for one source-neutral V8 ingestion run."""

from __future__ import annotations

import argparse
import importlib
import os
import sys
from pathlib import Path
from typing import Any

import yaml

_default_runtime_root = Path(__file__).resolve().parent
_configured_runtime_root = os.getenv("EGP_INGESTION_ROOT")
RUNTIME_ROOT = (
    Path(_configured_runtime_root).resolve()
    if _configured_runtime_root
    else _default_runtime_root
)
DEFAULT_CONNECTOR_ROOT = _default_runtime_root.parent / "connector"
_configured_connector_root = os.getenv("EGP_CONNECTOR_ROOT")
CONNECTOR_ROOT = (
    Path(_configured_connector_root).resolve()
    if _configured_connector_root
    else DEFAULT_CONNECTOR_ROOT
)
for _path in (DEFAULT_CONNECTOR_ROOT, CONNECTOR_ROOT, RUNTIME_ROOT):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from core.checkpoint import IngestionState
from core.ingestion import IngestionOrchestrator
from core.models import RunContext, utc_now_iso
from storage.local_filesystem import LocalFilesystemSink


def _load_symbol(path: str) -> Any:
    module_name, symbol_name = path.split(":", 1)
    return getattr(importlib.import_module(module_name), symbol_name)


def _resolve(base: Path, value: str) -> Path:
    candidate = Path(value)
    return candidate if candidate.is_absolute() else (base / candidate).resolve()


def build_from_config(config_path: Path, run_id: str):
    config_path = config_path.resolve()
    config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    base = config_path.parent
    source = config["source"]
    runtime = config["runtime"]
    storage = config["storage"]
    input_root = _resolve(base, source["input_root"])
    run_root = _resolve(base, str(Path(runtime["state_database"]).parent.parent))
    context = RunContext(
        run_id=run_id,
        source_id=str(source["id"]),
        logical_date=str(source["logical_date"]),
        partition_key=str(source.get("partition_key") or source["logical_date"]),
        partition_kind=str(source.get("partition_kind") or "logical_date"),
        run_root=run_root,
        source_output=input_root,
        started_at=utc_now_iso(),
    )
    connector_type = _load_symbol(str(source["connector"]))
    connector_kwargs = {}
    if source.get("state_file"):
        connector_kwargs["state_file"] = _resolve(base, str(source["state_file"]))
    connector = connector_type(input_root, **connector_kwargs)
    backend = str(storage["backend"]).lower()
    if backend == "local":
        sink = LocalFilesystemSink(_resolve(base, storage["root"]))
    elif backend == "minio":
        try:
            from minio import Minio
            from storage.minio_storage import MinioStorageSink
        except ImportError as exc:
            raise ValueError("storage.backend=minio requires the minio package") from exc
        settings = storage.get("minio") or {}
        endpoint = str(settings.get("endpoint") or os.getenv("MINIO_ENDPOINT", "127.0.0.1:9000"))
        access_key = str(settings.get("access_key") or os.getenv("MINIO_ACCESS_KEY", ""))
        secret_key = str(settings.get("secret_key") or os.getenv("MINIO_SECRET_KEY", ""))
        if not access_key or not secret_key:
            raise ValueError("MinIO credentials must be set in storage.minio or MINIO_ACCESS_KEY/MINIO_SECRET_KEY")
        secure = bool(settings.get("secure", False))
        bucket = str(settings.get("bucket") or "egp-raw")
        sink = MinioStorageSink(Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=secure), bucket)
    else:
        raise ValueError(f"unsupported storage backend: {backend}")
    state = IngestionState(_resolve(base, runtime["state_database"]))
    return context, IngestionOrchestrator(connector, sink, state)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    context, orchestrator = build_from_config(args.config, args.run_id)
    summary = orchestrator.run_once(context)
    print(
        "ingestion summary: "
        f"discovered={summary.discovered} materialized={summary.materialized} "
        f"stored={summary.stored} failed={summary.failed} "
        f"artifacts_stored={summary.artifacts_stored}"
    )
    return 0 if summary.failed == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
