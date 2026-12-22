"""Run a self-contained connector from a YAML configuration file."""

from __future__ import annotations

import argparse
import importlib
import json
import os
import sys
from pathlib import Path
from typing import Any

import yaml

from core.checkpoint import IngestionState
from core.ingestion import IngestionOrchestrator
from core.models import RunContext, utc_now_iso
from storage.local_filesystem import LocalFilesystemSink
from storage.minio_storage import MinioStorageSink


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run a connector into local storage or MinIO.")
    parser.add_argument("--config", required=True, help="Path to connector YAML configuration")
    parser.add_argument("--run-id", required=True, help="Stable identifier for this run")
    parser.add_argument("--input-root", help="Override source.input_root for this run")
    parser.add_argument("--date", help="Override both logical_date and partition_key (YYYY-MM-DD)")
    parser.add_argument("--run-root", help="Override runtime.run_root for this run")
    arguments = parser.parse_args(argv)
    try:
        config_path = Path(arguments.config).resolve()
        config = _load_config(config_path)
        source = _section(config, "source")
        runtime = _section(config, "runtime")
        source_id = _text(source, "id")
        input_root = _path(config_path.parent, arguments.input_root or _text(source, "input_root"))
        run_root = _path(
            config_path.parent,
            arguments.run_root or str(runtime.get("run_root") or Path("runs") / arguments.run_id),
        )
        state_database = _path(config_path.parent, str(runtime.get("state_database") or run_root / "ingestion.sqlite3"))
        connector = _load_connector(_text(source, "connector"), input_root, source)
        if connector.describe().source_id != source_id:
            raise ValueError("source.id does not match connector source_id")
        context = RunContext(
            run_id=arguments.run_id,
            source_id=source_id,
            logical_date=arguments.date or _text(source, "logical_date"),
            partition_key=arguments.date or _text(source, "partition_key"),
            partition_kind=_text(source, "partition_kind"),
            run_root=run_root,
            source_output=input_root,
            started_at=utc_now_iso(),
        )
        connector_health = connector.health_check()
        if not connector_health.healthy:
            raise RuntimeError(connector_health.message)
        sink = _build_sink(config_path.parent, _section(config, "storage"))
        sink_health = sink.health_check()
        if not sink_health.healthy:
            raise RuntimeError(sink_health.message)
        retry_delays = tuple(float(delay) for delay in runtime.get("retry_delays", [5, 30, 120]))
        summary = IngestionOrchestrator(connector, sink, IngestionState(state_database), retry_delays=retry_delays).run_once(context)
        connector_summary = connector.finalize_run(context)
        print(json.dumps({
            "run_id": arguments.run_id,
            "source_id": source_id,
            "summary": {
                "discovered": summary.discovered,
                "materialized": summary.materialized,
                "stored": summary.stored,
                "failed": summary.failed,
                "artifacts_stored": summary.artifacts_stored,
            },
            "connector_summary": {
                "discovered": connector_summary.discovered,
                "materialized": connector_summary.materialized,
            },
            "events_path": str(summary.events_path) if summary.events_path else None,
        }, ensure_ascii=False))
        return 0 if summary.failed == 0 else 1
    except Exception as exc:
        print(f"ingestion failed: {exc}", file=sys.stderr)
        return 1


def _load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as stream:
        payload = yaml.safe_load(stream)
    if not isinstance(payload, dict):
        raise ValueError("configuration must be a YAML mapping")
    return payload


def _section(config: dict[str, Any], name: str) -> dict[str, Any]:
    section = config.get(name)
    if not isinstance(section, dict):
        raise ValueError(f"configuration section '{name}' must be a mapping")
    return section


def _text(section: dict[str, Any], name: str) -> str:
    value = section.get(name)
    if value is None:
        raise ValueError(f"configuration value '{name}' must be a non-empty string")
    text = str(value).strip()
    if not text:
        raise ValueError(f"configuration value '{name}' must be a non-empty string")
    return text


def _path(base: Path, value: str) -> Path:
    path = Path(value)
    return path.resolve() if path.is_absolute() else (base / path).resolve()


def _load_connector(path: str, input_root: Path, source: dict[str, Any]):
    module_name, separator, class_name = path.partition(":")
    if not separator or not module_name or not class_name:
        raise ValueError("source.connector must use module.path:ClassName")
    connector_class = getattr(importlib.import_module(module_name), class_name)
    kwargs: dict[str, Any] = {}
    if "minimum_file_age_seconds" in source:
        kwargs["minimum_file_age_seconds"] = float(source["minimum_file_age_seconds"])
    return connector_class(input_root, **kwargs)


def _build_sink(config_root: Path, storage: dict[str, Any]):
    backend = _text(storage, "backend").lower()
    if backend == "local":
        return LocalFilesystemSink(_path(config_root, _text(storage, "local_root")))
    if backend != "minio":
        raise ValueError("storage.backend must be 'local' or 'minio'")
    settings = _section(storage, "minio")
    endpoint = str(settings.get("endpoint") or os.environ.get("MINIO_ENDPOINT") or "").strip()
    access_key = os.environ.get("MINIO_ACCESS_KEY", "")
    secret_key = os.environ.get("MINIO_SECRET_KEY", "")
    if not endpoint or not access_key or not secret_key:
        raise ValueError("MinIO requires endpoint plus MINIO_ACCESS_KEY and MINIO_SECRET_KEY")
    from minio import Minio

    return MinioStorageSink(
        Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=bool(settings.get("secure", False))),
        _text(settings, "bucket"),
    )


if __name__ == "__main__":
    raise SystemExit(main())
