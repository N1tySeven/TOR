"""Synthetic loopback benchmark for the Artifact v2 publisher."""
import hashlib
import json
import os
from pathlib import Path
import statistics
import tempfile
import time
import uuid

from minio import Minio

from artifact_publisher_v2 import publish_records_parallel
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key


def main():
    endpoint = os.getenv("ARTIFACT_V2_TEST_ENDPOINT", "127.0.0.1:39100")
    if endpoint not in {"127.0.0.1:39100", "localhost:39100"}:
        raise SystemExit("Refusing non-loopback endpoint")
    client = Minio(endpoint, access_key=os.environ["ARTIFACT_V2_TEST_ACCESS_KEY"],
                   secret_key=os.environ["ARTIFACT_V2_TEST_SECRET_KEY"], secure=False)
    workers = (1, 2, 4, 8)
    rounds, records_count, bytes_per_record = 3, 12, 1024 * 1024
    output = []
    try:
        with tempfile.TemporaryDirectory() as temp:
            records = []
            total_bytes = records_count * bytes_per_record
            for index in range(records_count):
                path = Path(temp) / f"body-{index}.bin"
                body = hashlib.sha256(str(index).encode()).digest() * (bytes_per_record // 32)
                path.write_bytes(body)
                sha = hashlib.sha256(body).hexdigest()
                entry = ArtifactEntry(f"bench-{index}", "raw", path.name, "fixture://benchmark",
                                      len(body), sha, blob_key(sha))
                manifest = RecordManifest("bench", "2026-12", f"record-{index:03}", "v1", (entry,))
                records.append((manifest, {entry.occurrence_id: path}))
            for worker_count in workers:
                fresh_seconds, resume_seconds = [], []
                for round_index in range(rounds):
                    # Each timed fresh pass starts against a clean, isolated bucket.
                    bucket = "artifact-v2-bench-" + uuid.uuid4().hex[:10]
                    client.make_bucket(bucket)
                    try:
                        start = time.perf_counter()
                        first = publish_records_parallel(client, bucket, records, max_workers=worker_count)
                        fresh_seconds.append(time.perf_counter() - start)
                        uploaded = sum(r["blobs_uploaded"] for r in first)
                        if uploaded != records_count:
                            raise RuntimeError(f"Fresh-upload pass uploaded {uploaded} of {records_count} blobs")
                        start = time.perf_counter()
                        second = publish_records_parallel(client, bucket, records, max_workers=worker_count)
                        resume_seconds.append(time.perf_counter() - start)
                        reused = sum(r["blobs_reused"] for r in second)
                        if reused != records_count:
                            raise RuntimeError(f"Resume pass reused {reused} of {records_count} blobs")
                    finally:
                        for item in client.list_objects(bucket, recursive=True):
                            client.remove_object(bucket, item.object_name)
                        client.remove_bucket(bucket)
                output.append({
                    "workers": worker_count,
                    "fresh_seconds": fresh_seconds,
                    "fresh_records_per_second_median": records_count / statistics.median(fresh_seconds),
                    "fresh_mib_per_second_median": total_bytes / (1024 * 1024) / statistics.median(fresh_seconds),
                    "resume_seconds": resume_seconds,
                    "resume_records_per_second_median": records_count / statistics.median(resume_seconds),
                })
        print(json.dumps({"rounds": rounds, "records_per_round": records_count,
                          "bytes_per_record": bytes_per_record, "results": output}, indent=2))
    finally:
        pass


if __name__ == "__main__":
    main()
