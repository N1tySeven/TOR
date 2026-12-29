"""Single storage route per split DAG run. Never fall back between targets."""
from dataclasses import dataclass, field
from pathlib import Path
import os
import re
from urllib.parse import urlsplit


@dataclass(frozen=True)
class StorageTarget:
    endpoint: str
    secure: bool
    credentials: dict = field(repr=False)
    egp: str
    registry: str
    dbd: str
    rss: str

    def client(self):
        from minio import Minio
        return Minio(self.endpoint, access_key=self.credentials["MINIO_ACCESS_KEY"],
                     secret_key=self.credentials["MINIO_SECRET_KEY"], secure=self.secure)


def resolve(mode, name):
    from dotenv import dotenv_values
    if mode not in ("fixture", "live") or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?", name):
        raise ValueError("Invalid split mode or namespace")
    if not name.startswith(mode + "-"):
        raise ValueError("Namespace must match fixture-/live- mode")
    if mode == "live":
        if os.getenv("SPLIT_ALLOW_LIVE") != "true":
            raise ValueError("Live mode disabled; set SPLIT_ALLOW_LIVE=true on the worker")
        if not os.getenv("PIPELINE_SILO_ENV"):
            raise ValueError("Missing SILO mount: use portable/silo.yaml")
        path = Path(os.environ["PIPELINE_SILO_ENV"])
    else:
        if os.environ["PIPELINE_MINIO_ENDPOINT"] != "minio:9000":
            raise ValueError("Only Docker minio:9000 is allowed for fixture")
        path = Path(os.environ["PIPELINE_MINIO_ENV"])
    if not path.is_file():
        raise ValueError("Missing storage settings for " + mode)
    settings = dotenv_values(path, encoding="utf-8-sig", interpolate=False)
    keys = {k: settings.get(k) for k in ("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY")}
    if not all(keys.values()):
        raise ValueError("Missing access/secret key for " + mode)
    if mode == "fixture":
        if settings.get("MINIO_ENDPOINT"):
            raise ValueError("Fixture requires the local minio.env, not a remote endpoint")
        return StorageTarget("minio:9000", False, keys, "egp-split-test-" + name,
                             "common-identifiers-test-" + name, "dbd-split-test-" + name,
                             "rss-split-test-" + name)
    url = urlsplit(settings.get("MINIO_ENDPOINT") or "")
    if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
            or url.path not in ("", "/") or url.query or url.fragment or url.netloc.endswith(":")
            or url.hostname.lower().rstrip(".") in ("minio", "localhost", "127.0.0.1", "::1")
            or any(c.isspace() for c in url.netloc) or url.port == 0):
        raise ValueError("MINIO_ENDPOINT must be an external HTTP(S) S3 API URL without credentials or path")
    console = urlsplit(settings.get("MINIO_CONSOLE") or "")
    if console.hostname and (console.hostname, console.port) == (url.hostname, url.port):
        raise ValueError("SILO API cannot use the console endpoint")
    return StorageTarget(url.netloc, url.scheme == "https", keys, "egp-batch-cleaned",
                         "identifier-registry", "dbd-raw", "egp-rss-raw")


if __name__ == "__main__":
    # Read-only smoke test: never call ensure(), make_bucket() or publish().
    import argparse
    parser = argparse.ArgumentParser(description="Check S3 bucket visibility without writing")
    parser.add_argument("mode", choices=("fixture", "live"))
    args = parser.parse_args()
    target = resolve(args.mode, args.mode + "-probe")
    client = target.client()
    print(f"{args.mode} endpoint={target.endpoint} TLS={target.secure}")
    for bucket in (target.egp, target.registry, target.dbd, target.rss):
        print(bucket, "exists" if client.bucket_exists(bucket) else "missing")
