"""An independent, synthetic contributor; never accesses a live source."""
import os
import re
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).absolute().parent.parent))
from dotenv import dotenv_values
from minio import Minio
import identifier_registry as registry

namespace = os.environ["SPLIT_NAMESPACE"]
if not re.fullmatch(r"fixture-[a-z0-9-]{1,24}", namespace) or os.environ["PIPELINE_MINIO_ENDPOINT"] != "minio:9000":
    raise ValueError("Synthetic contributor requires isolated fixture namespace")
s = dotenv_values(os.environ["PIPELINE_MINIO_ENV"], encoding="utf-8-sig")
client = Minio("minio:9000", access_key=s["MINIO_ACCESS_KEY"], secret_key=s["MINIO_SECRET_KEY"], secure=False)
store = registry.RegistryStore(client, "common-identifiers-test-" + namespace)
store.ensure()


def record(value, key, parent=""):
    return {"identifier_value": value, "source_record_id": key, "role": "synthetic",
            "source_artifact_key": "synthetic/source-fixture.csv", "source_row": "2",
            "parent_identifier_value": parent}


rows = {
    registry.JP: [record("0123456789012", "company-overlap"), record("0345678901234", "company-new"),
                  record("0000000000001", "company-no-match")],
    registry.DEPT: [record("0030", "agency-overlap"), record("0806", "agency-new")],
    registry.SUB: [record("003001", "sub-overlap", "0030"), record("080601", "sub-new", "0806")],
}
for kind, observations in rows.items():
    result = registry.publish(store, kind, "synthetic-independent-source", "2026-12-22", "fixture-v1", observations)
    print("REGISTRY_SYNTHETIC_SOURCE " + json.dumps({"type": kind, **result}), flush=True)
