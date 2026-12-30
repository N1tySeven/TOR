"""Loopback-only SILO integration test; uses fixture bytes and a disposable bucket."""
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import tempfile
import uuid
from types import SimpleNamespace

from minio import Minio

from artifact_batch_v2 import BatchPublishError, publish_batch_resumable
from artifact_v2_adapter import from_source_record
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key
from artifact_publisher_v2 import publish_record


class FailManifestOnce:
    """Delegate to S3 but fail exactly one selected manifest PUT before commit."""

    def __init__(self, client, key_to_fail):
        self.client = client
        self.key_to_fail = key_to_fail
        self.failed = False
        self.puts = []

    def __getattr__(self, name):
        return getattr(self.client, name)

    def put_object(self, bucket, key, *args, **kwargs):
        self.puts.append(key)
        return self.client.put_object(bucket, key, *args, **kwargs)

    def _put_object(self, bucket, key, data, headers=None):
        self.puts.append(key)
        if key == self.key_to_fail and not self.failed:
            self.failed = True
            raise OSError("fixture interruption before manifest commit")
        return self.client._put_object(bucket, key, data, headers=headers)


class _PreflightBarrierClient:
    """Force separate processes to both observe one manifest key as absent."""

    def __init__(self, client, key, barrier):
        self.client = client
        self.key = key
        self.barrier = barrier

    def __getattr__(self, name):
        return getattr(self.client, name)

    def stat_object(self, bucket, key):
        if key != self.key:
            return self.client.stat_object(bucket, key)
        try:
            return self.client.stat_object(bucket, key)
        except Exception as exc:
            missing = (getattr(exc, "status_code", None) == 404
                       or str(getattr(exc, "code", "")) in {"NoSuchKey", "NotFound"})
            if not missing:
                raise
            self.barrier.wait(timeout=30)
            raise FileNotFoundError(key)


def _race_writer(endpoint, access_key, secret_key, bucket, barrier, original_name, results):
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
    body = b"separate-process immutable-manifest race fixture\n"
    digest = hashlib.sha256(body).hexdigest()
    entry = ArtifactEntry("same-occurrence", "raw_file", original_name, "fixture://same-source",
                          len(body), digest, blob_key(digest),
                          {"project_id": "69000000001", "jp_no": "0123456789012"})
    manifest = RecordManifest("race-probe", "2026-12-30", "fixture-race-1", "v1", (entry,))
    key = record_key(manifest.source, manifest.partition, manifest.record_id, manifest.version)
    try:
        result = publish_record(_PreflightBarrierClient(client, key, barrier), bucket,
                                manifest, {entry.occurrence_id: body})
        results.put(("published", original_name, result["manifest_created"]))
    except ValueError as exc:
        if "Immutable manifest conflict" not in str(exc):
            results.put(("unexpected_error", original_name, type(exc).__name__))
        else:
            results.put(("conflict", original_name, False))


def _cross_process_manifest_race(endpoint, access_key, secret_key):
    ctx = multiprocessing.get_context("spawn")
    bucket = "artifact-v2-race-" + uuid.uuid4().hex[:12]
    client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
    client.make_bucket(bucket)
    try:
        barrier, results = ctx.Barrier(2), ctx.Queue()
        workers = [ctx.Process(target=_race_writer, args=(endpoint, access_key, secret_key,
                                                          bucket, barrier, name, results))
                   for name in ("first.pdf", "second.pdf")]
        for worker in workers:
            worker.start()
        outcomes = [results.get(timeout=45) for _ in workers]
        for worker in workers:
            worker.join(timeout=45)
            if worker.is_alive():
                worker.terminate()
                worker.join()
                raise AssertionError("SILO race worker did not finish")
            if worker.exitcode != 0:
                raise AssertionError("SILO race worker exited abnormally")
        if sorted(item[0] for item in outcomes) != ["conflict", "published"]:
            raise AssertionError(f"Unexpected concurrent manifest outcomes: {outcomes}")
        manifests = [item.object_name for item in client.list_objects(bucket, prefix="records/", recursive=True)]
        blobs = [item.object_name for item in client.list_objects(bucket, prefix="blobs/", recursive=True)]
        if len(manifests) != 1 or len(blobs) != 1:
            raise AssertionError(f"Unexpected raced inventory: manifests={len(manifests)} blobs={len(blobs)}")
        from artifact_v2 import RecordManifest
        response = client.get_object(bucket, manifests[0])
        try:
            stored = json.loads(response.read())
        finally:
            response.close()
            response.release_conn()
        winner = next(item for item in outcomes if item[0] == "published")
        if stored["artifacts"][0]["original_name"] != winner[1]:
            raise AssertionError("Conflicting writer replaced the winning manifest")
        print("PASS SILO cross_process_manifest_race=one_winner_one_conflict immutable=true")
    finally:
        for item in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, item.object_name)
        client.remove_bucket(bucket)


def main():
    endpoint = os.environ.get("ARTIFACT_V2_TEST_ENDPOINT", "127.0.0.1:39100")
    if endpoint not in {"127.0.0.1:39100", "localhost:39100"}:
        raise SystemExit("Refusing non-loopback endpoint")
    client = Minio(endpoint, access_key=os.environ["ARTIFACT_V2_TEST_ACCESS_KEY"],
                   secret_key=os.environ["ARTIFACT_V2_TEST_SECRET_KEY"], secure=False)
    access_key = os.environ["ARTIFACT_V2_TEST_ACCESS_KEY"]
    secret_key = os.environ["ARTIFACT_V2_TEST_SECRET_KEY"]
    bucket = "artifact-v2-" + uuid.uuid4().hex[:12]
    client.make_bucket(bucket)
    try:
        body = b"fixture-only repeated source artifact\n"
        sha = hashlib.sha256(body).hexdigest()
        with tempfile.TemporaryDirectory() as temp, tempfile.TemporaryDirectory() as receipt_temp:
            path = Path(temp) / "evidence.pdf"
            path.write_bytes(body)

            def record(source, record_id, partition, version, logical_name):
                artifact = SimpleNamespace(artifact_id=f"{source}-{logical_name}",
                    logical_artifact_key=logical_name, original_filename="หลักฐาน.pdf",
                    storage_key=f"source/{source}/{record_id}/{logical_name}",
                    size_bytes=len(body), sha256=sha)
                source_record = SimpleNamespace(source_id=source, source_record_id=record_id,
                    partition_key=partition, record_version_id=version, record_type="fixture",
                    partition_kind="logical_date", run_id=f"fixture-{source}-{record_id}",
                    retrieved_at="2026-12-29T00:00:00Z", source_metadata={"fixture": True},
                    artifacts=(artifact,))
                return from_source_record(source_record, {logical_name: path})

            dbd = record("dbd-datawarehouse", "0012345678901", "2026-12-29", "rv-dbd1", "profile.pdf")
            rss = record("egp-rss", "69000000001", "2026-12-29", "rv-rss1", "notice.pdf")
            records = [dbd, rss]
            fail_key = "records/egp-rss/2026-12-29/69000000001/rv-rss1/manifest.json"
            fault_client = FailManifestOnce(client, fail_key)
            receipt_path = Path(receipt_temp) / "raw-receipt.json"
            try:
                publish_batch_resumable(
                    fault_client, bucket, records, receipt_path,
                    target_id=f"silo-lab:{endpoint}/{bucket}",
                    input_fingerprint="fixture:dbd-rss-identical-pdf-v1", max_workers=2)
            except BatchPublishError as exc:
                partial = exc.receipt
            else:
                raise AssertionError("Fault injection did not stop the first publication pass")
            assert partial["status"] == "partial", partial
            assert len(partial["verified_records"]) == 1, partial

            # Simulate a new process resuming from the same local receipt.
            resumed = publish_batch_resumable(
                fault_client, bucket, records, receipt_path,
                target_id=f"silo-lab:{endpoint}/{bucket}",
                input_fingerprint="fixture:dbd-rss-identical-pdf-v1", max_workers=2)
            assert resumed["status"] == "complete", resumed
            assert resumed["blobs_uploaded"] == 0, resumed
            assert resumed["blobs_reused"] == 2, resumed
            warm = publish_batch_resumable(
                fault_client, bucket, records, receipt_path,
                target_id=f"silo-lab:{endpoint}/{bucket}",
                input_fingerprint="fixture:dbd-rss-identical-pdf-v1", max_workers=2)
            assert warm["blobs_uploaded"] == 0, warm
            assert warm["blobs_reused"] == 2, warm

        blobs = [o.object_name for o in client.list_objects(bucket, prefix="blobs/", recursive=True)]
        manifests = [o.object_name for o in client.list_objects(bucket, prefix="records/", recursive=True)]
        assert len(blobs) == 1, blobs
        assert len(manifests) == 2, manifests
        assert sum(key.startswith("blobs/") for key in fault_client.puts) == 1, fault_client.puts
        assert len([k for k in manifests if "/dbd-datawarehouse/" in k]) == 1
        assert len([k for k in manifests if "/egp-rss/" in k]) == 1
        print(f"PASS bucket={bucket} backend=SILO parallel=2 fault_resume=true warm_resume=true "
              f"cross_source=true sha256={sha[:12]} blobs={len(blobs)} manifests={len(manifests)}")
    finally:
        for item in client.list_objects(bucket, recursive=True):
            client.remove_object(bucket, item.object_name)
        client.remove_bucket(bucket)
    print("PASS fixture bucket cleaned")
    _cross_process_manifest_race(endpoint, access_key, secret_key)


if __name__ == "__main__":
    main()
