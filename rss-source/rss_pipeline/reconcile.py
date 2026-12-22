"""Verify object bytes as well as the CIM commit, including after a crash."""

import json
import hashlib
try:
    from minio.error import S3Error
except ImportError:
    class S3Error(Exception):
        code = ""


def read(sink, key, hash_only=False):
    if hasattr(sink, "root"):
        data = (sink.root / key).read_bytes()
        return hashlib.sha256(data).hexdigest() if hash_only else data
    try:
        response = sink.client.get_object(sink.bucket, key)
    except S3Error as e:
        if e.code in ("NoSuchKey", "NoSuchObject"):
            raise FileNotFoundError(key) from e
        raise
    try:
        if not hash_only:
            return response.read()
        sha = hashlib.sha256()
        for block in response.stream(1024 * 1024):
            sha.update(block)
        return sha.hexdigest()
    finally:
        response.close()
        response.release_conn()


def verify(sink, record):
    prefix = record.artifacts[0].storage_key.split("/artifacts/")[0]
    if not read(sink, prefix + "/_STORED").strip():
        raise ValueError("empty marker")
    manifest = json.loads(read(sink, prefix + "/record-manifest.json"))
    if manifest["source_metadata"] != record.source_metadata:
        raise ValueError("manifest mismatch")
    entries = manifest["artifacts"]
    if len(entries) != len(record.artifacts):
        raise ValueError("manifest count")
    for a in record.artifacts:
        if not any(
            x["storage_key"] == a.storage_key
            and x["sha256"] == a.sha256
            and x["size_bytes"] == a.size_bytes
            for x in entries
        ):
            raise ValueError("unexpected object")
        if read(sink, a.storage_key, True) != a.sha256:
            raise ValueError("object digest mismatch")
    if not sink.verify_record(record).valid:
        raise ValueError("invalid commit")


def reconcile(db, ctx, connector, sink):
    for row in connector.scoped(db, ctx):
        rid, v = row["rid"], row["version"]
        state, error = "verified", None
        try:
            path = connector.root / ctx.partition_key / rid / v
            record = connector.load(ctx, path).record
            verify(sink, record)
        except FileNotFoundError:
            state, error = "retry", "missing commit or file"
        except (ValueError, KeyError, TypeError, OSError, S3Error) as exc:
            state, error = "blocked", type(exc).__name__
        with db:
            db.execute(
                "UPDATE deliveries SET status=?,error=? WHERE rid=? AND version=?",
                (state, error, rid, v),
            )
            db.execute(
                "INSERT INTO events(job,status,error) VALUES(?,?,?)",
                (rid + "/" + v, state, error),
            )


def report(db, ctx, submitted):
    scope = "SELECT q FROM run_queries WHERE run=?"
    queries = [
        dict(r)
        for r in db.execute(
            f"""SELECT params,status,error,next_retry_at,
        (SELECT expected FROM attempts WHERE q=queries.id ORDER BY id DESC LIMIT 1) expected,
        (SELECT received FROM attempts WHERE q=queries.id ORDER BY id DESC LIMIT 1) received,
        (SELECT skipped FROM attempts WHERE q=queries.id ORDER BY id DESC LIMIT 1) skipped,
        (SELECT id FROM attempts WHERE q=queries.id ORDER BY id DESC LIMIT 1) attempt_id
        FROM queries WHERE id IN ({scope})""",
            (ctx.run_id,),
        )
    ]
    pending = [
        dict(r)
        for r in db.execute(
            f"""SELECT id,rid,status,error,next_retry_at FROM downloads w
        WHERE q IN ({scope}) AND (status!='done' OR NOT EXISTS (
            SELECT 1 FROM deliveries d WHERE d.rid=w.rid AND d.version=w.version))""",
            (ctx.run_id,),
        )
    ]
    results = db.execute(
        f"""SELECT DISTINCT d.rid,d.version,d.status,d.error FROM deliveries d
        JOIN downloads w ON w.rid=d.rid AND w.version=d.version WHERE w.q IN ({scope})""",
        (ctx.run_id,),
    ).fetchall()
    blocked = [dict(r) for r in results if r["status"] != "verified"]
    gaps = [q for q in queries if q["status"] != "complete"]
    source_limited = [
        q
        for q in gaps
        if q["status"] == "coverage_gap"
        and q["skipped"] == 0
        and q["expected"] is not None
        and 0 < q["received"] < q["expected"]
    ]
    blockers = [q for q in gaps if q not in source_limited]
    collection_complete = bool(queries) and not (blockers or pending or blocked)
    return {
        "day": ctx.partition_key,
        "run_id": ctx.run_id,
        "queries": len(queries),
        "coverage_issues": gaps,
        "source_limited_queries": source_limited,
        "blocking_queries": blockers,
        "collection_complete": collection_complete,
        "source_coverage_complete": bool(queries) and not gaps,
        "pending_downloads": pending,
        "unverified": blocked,
        "submitted": submitted,
        "announcements": len({r["rid"] for r in results}),
        "versions": len(results),
        "verified": len(results) - len(blocked),
        "status": (
            "partial"
            if not collection_complete
            else "complete_with_coverage_gap"
            if gaps
            else "complete"
        ),
    }
