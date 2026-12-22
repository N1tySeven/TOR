"""Small mapping helpers kept separate from output-directory scanning."""

from __future__ import annotations

from pathlib import Path

from core.validation import validate_completed_record


def project_is_ready(project_dir: Path) -> bool:
    return (
        project_dir.is_dir()
        and project_dir.name != ".partial"
        and (project_dir / ".download-complete").is_file()
    )


def validate_project(project_dir: Path):
    return validate_completed_record(project_dir)
