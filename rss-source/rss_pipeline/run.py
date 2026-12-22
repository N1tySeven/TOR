"""Manual, isolated RSS collector. No upstream network unless --live is set."""

import argparse
import csv
import json
import os
import sys
import time
import uuid
from contextlib import closing
from pathlib import Path
from filelock import FileLock
from . import ROOT
from .state import connect, plan_queries, plan_subdept_queries, register, save_feed
from .feed import Live, Pause, retry_seconds
from .bundles import fetch_files, stage_bundle
from .identity import SOURCE
from .reconcile import reconcile, report
from connectors.egp_rss.connector import RSSConnector
from core.checkpoint import IngestionState
from core.ingestion import IngestionOrchestrator
from core.models import RunContext, utc_now_iso
from storage.local_filesystem import LocalFilesystemSink
from storage.minio_storage import MinioStorageSink


def start(db, ctx, queries, mode):
    with db:
        db.execute(
            "INSERT INTO runs(id,day,mode) VALUES(?,?,?)",
            (ctx.run_id, ctx.partition_key, mode),
        )
        for table in ("queries", "downloads"):
            db.execute(f"UPDATE {table} SET status='pending' WHERE status='running'")
        for q in queries:
            key = register(db, q)
            db.execute("INSERT INTO run_queries VALUES(?,?)", (ctx.run_id, key))
            if mode == "recheck":
                db.execute(
                    "UPDATE queries SET status='pending',tries=0,error=NULL WHERE id=?",
                    (key,),
                )
                db.execute(
                    "UPDATE downloads SET status='pending',tries=0 WHERE q=? AND status='failed'",
                    (key,),
                )


def process(db, ctx, source, *, max_cooldown_waits=0, deadline=None):
    cooldown_waits = 0
    for table, field in (("queries", "id"), ("downloads", "q")):
        while True:
            jobs = db.execute(
                f"""SELECT * FROM {table} WHERE {field} IN
               (SELECT q FROM run_queries WHERE run=?) AND status IN ('pending','retry_wait')
               AND next_retry_at<=? ORDER BY rowid""",
                (ctx.run_id, time.time()),
            ).fetchall()
            if not jobs:
                break
            paused = False
            for job in jobs:
                if db.execute(
                    "SELECT 1 FROM cooldown WHERE until>?", (time.time(),)
                ).fetchone():
                    return
                key = job["id"]
                with db:
                    db.execute(
                        f"UPDATE {table} SET status='running',tries=tries+1 WHERE id=?",
                        (key,),
                    )
                try:
                    if table == "queries":
                        q = json.loads(job["params"])
                        save_feed(db, q, source.feed(q))
                    else:
                        item = json.loads(job["item"])
                        cache = ctx.source_output / ".partial" / str(key)
                        files = fetch_files(item["links"], cache, source.get)
                        path = stage_bundle(item, files, ctx.source_output)
                        with db:
                            db.execute(
                                "INSERT OR IGNORE INTO deliveries(day,rid,version) VALUES(?,?,?)",
                                (ctx.partition_key, job["rid"], path.name),
                            )
                            db.execute(
                                "UPDATE downloads SET status='done',version=?,error=NULL WHERE id=?",
                                (path.name, key),
                            )
                        for url in files:
                            from .identity import digest

                            cached = cache / digest(url.encode())
                            cached.unlink(missing_ok=True)
                            cached.with_suffix(".sha").unlink(missing_ok=True)
                        if not any(cache.iterdir()):
                            cache.rmdir()
                except (OSError, ValueError, Pause) as exc:
                    pause = isinstance(exc, Pause)
                    window = pause and str(exc) == "window"
                    error = str(exc) if pause else type(exc).__name__
                    tries = job["tries"] + int(not window)
                    wait = max(
                        exc.delay if pause else 0, retry_seconds(None, max(tries, 1))
                    )
                    if (
                        pause
                        and not window
                        and cooldown_waits < max_cooldown_waits
                        and (deadline is None or (time.monotonic() + wait) < deadline)
                    ):
                        cooldown_waits += 1
                        time.sleep(wait)
                        with db:
                            db.execute(
                                f"UPDATE {table} SET status='pending',error=?,next_retry_at=0,tries=? WHERE id=?",
                                (error, tries, key),
                            )
                            db.execute(
                                "INSERT INTO events(job,status,error) VALUES(?,?,?)",
                                (f"{table}:{key}", "cooldown_wait", error),
                            )
                        paused = True
                        break
                    until = time.time() + wait
                    status = "retry_wait" if window or tries < 4 else "failed"
                    with db:
                        db.execute(
                            f"UPDATE {table} SET status=?,error=?,next_retry_at=?,tries=? WHERE id=?",
                            (status, error, until, tries, key),
                        )
                        db.execute(
                            "INSERT INTO events(job,status,error) VALUES(?,?,?)",
                            (f"{table}:{key}", status, error),
                        )
                        if pause:
                            db.execute("INSERT INTO cooldown VALUES(?,?)", (until, error))
                    if pause:
                        return
            if not paused:
                break


def _drilldown_subdepts(db, ctx, subdepts_by_dept):
    rows = db.execute(
        """SELECT q.id, q.params,
           (SELECT expected FROM attempts WHERE q=q.id ORDER BY id DESC LIMIT 1) AS expected,
           (SELECT received FROM attempts WHERE q=q.id ORDER BY id DESC LIMIT 1) AS received
        FROM queries q
        JOIN run_queries rq ON rq.q = q.id
        WHERE rq.run = ? AND q.status = 'coverage_gap'""",
        (ctx.run_id,),
    ).fetchall()
    drilled_parent_ids = set()
    added = 0
    for row in rows:
        expected, received = row["expected"], row["received"]
        if expected is None or received is None or received <= 0 or received >= expected:
            continue
        q = json.loads(row["params"])
        if q.get("deptsub_id"):
            continue
        sub_depts = subdepts_by_dept.get(q["dept_id"])
        if not sub_depts:
            continue
        child_queries = plan_subdept_queries(
            q["day"], q["dept_id"], sub_depts, [q["type"]], q.get("method") or None
        )
        with db:
            for cq in child_queries:
                ckey = register(db, cq)
                db.execute("INSERT OR IGNORE INTO run_queries VALUES(?,?)", (ctx.run_id, ckey))
                added += 1
        drilled_parent_ids.add(row["id"])
    return drilled_parent_ids, added


def execute(
    root,
    queries,
    source,
    sink,
    mode="resume",
    *,
    subdepts_by_dept=None,
    max_cooldown_waits=0,
    max_runtime_seconds=None,
):
    if not queries or len({q["day"] for q in queries}) != 1:
        raise ValueError("one nonempty day per run")
    day = queries[0]["day"]
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    deadline = (time.monotonic() + max_runtime_seconds) if max_runtime_seconds else None
    with (
        FileLock(str(root / "writer.lock"), timeout=0),
        closing(connect(root / "collector.sqlite3")) as db,
    ):
        run = uuid.uuid4().hex
        ctx = RunContext(
            run,
            SOURCE,
            day,
            day,
            "logical_date",
            root / "runs" / run,
            root / "bundles",
            utc_now_iso(),
        )
        ctx.source_output.mkdir(exist_ok=True)
        start(db, ctx, queries, mode)
        process(db, ctx, source, max_cooldown_waits=max_cooldown_waits, deadline=deadline)
        drilled_parent_ids = set()
        if subdepts_by_dept:
            drilled_parent_ids, added = _drilldown_subdepts(db, ctx, subdepts_by_dept)
            if added:
                process(
                    db,
                    ctx,
                    source,
                    max_cooldown_waits=max_cooldown_waits,
                    deadline=deadline,
                )
        if not sink.health_check().healthy:
            raise RuntimeError("storage not available")
        c = RSSConnector(ctx.source_output, root / "collector.sqlite3")
        state = IngestionState(root / "cim.sqlite3")
        reconcile(db, ctx, c, sink)
        summary = IngestionOrchestrator(c, sink, state).run_once(ctx)
        reconcile(db, ctx, c, sink)
        result = report(db, ctx, summary.discovered)
        result["drilled_down_queries"] = len(drilled_parent_ids)
        result["backend"] = sink.backend_name
        if summary.failed:
            result["status"] = "partial"
            result["collection_complete"] = False
        result["published_to_minio"] = (
            sink.backend_name == "minio" and result["collection_complete"]
        )
        result["input_mode"] = "fixtures" if isinstance(source, Fixtures) else "live"
        if result["collection_complete"]:
            state.mark_run_complete(
                run, result["status"], {"verified": result["verified"]}, utc_now_iso()
            )
        else:
            state.set_run_status(run, "partial")
        payload = json.dumps(result, ensure_ascii=False, indent=2)
        with db:
            db.execute("UPDATE runs SET report=? WHERE id=?", (payload, run))
        (ctx.run_root / "report.json").write_text(payload, encoding="utf-8")
        (ctx.run_root / "coverage.json").write_text(
            json.dumps(
                {
                    k: result[k]
                    for k in (
                        "day",
                        "run_id",
                        "collection_complete",
                        "source_coverage_complete",
                        "coverage_issues",
                        "source_limited_queries",
                        "blocking_queries",
                    )
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return result


class Fixtures:
    def feed(self, q):
        return (ROOT / "rss_pipeline" / "fixtures" / (q["type"] + ".xml")).read_bytes()

    def get(self, url):
        if url != "https://process.gprocurement.go.th/demo":
            raise ValueError("unknown fixture")
        return b"%PDF-1.4\n%synthetic smoke test\n%%EOF"


def bucket_for(live):
    return "egp-rss-test" if live else "egp-rss-fixture-test"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date")
    p.add_argument("--dept-csv", type=Path)
    p.add_argument("--method")
    p.add_argument("--types", nargs="+", default=["15", "D0"])
    p.add_argument("--live", action="store_true")
    p.add_argument("--mode", choices=["resume", "recheck"], default="resume")
    p.add_argument("--minio", action="store_true")
    p.add_argument("--runtime-root", type=Path, default=ROOT / "var/rss")
    args = p.parse_args()
    root = args.runtime_root / ("live" if args.live else "fixtures")
    if args.live:
        if not args.date:
            p.error("live requires --date")
        if args.dept_csv:
            with args.dept_csv.open(encoding="utf-8-sig", newline="") as f:
                departments = [row["dept_code"].strip() for row in csv.DictReader(f)]
        else:
            from scraper.egp_scraper import fetch_dept_ids_from_db

            departments = fetch_dept_ids_from_db(os.environ["RSS_DSN"])
        queries = plan_queries(args.date, departments, args.types, args.method)
        source = Live()
    else:
        if args.date or args.dept_csv or args.method or args.types != ["15", "D0"]:
            p.error(
                "fixtures have a fixed scope; use --live only for authorized upstream queries"
            )
        queries = plan_queries("2026-11-01", ["0304"], args.types)
        source = Fixtures()
    if args.minio:
        from minio import Minio

        client = Minio(
            os.environ["RSS_MINIO_ENDPOINT"],
            access_key=os.environ["RSS_MINIO_ACCESS_KEY"],
            secret_key=os.environ["RSS_MINIO_SECRET_KEY"],
            secure=os.getenv("RSS_MINIO_TLS", "1") == "1",
        )
        sink = MinioStorageSink(client, bucket_for(args.live))
    else:
        sink = LocalFilesystemSink(root / "local")
    result = execute(root, queries, source, sink, args.mode)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["collection_complete"] else 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:  # noqa: BLE001 - avoid leaking request URLs and DSNs to CLI logs
        print(
            "Fatal:",
            type(error).__name__,
            str(error) if isinstance(error, ValueError) else "",
            file=sys.stderr,
        )
        sys.exit(1)
