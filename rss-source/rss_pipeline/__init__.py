"""Standalone e-GP RSS collector, with the bundled CIM on the module path."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
for folder in ("ingestion_model", "connector"):
    sys.path.insert(0, str(ROOT / folder))
