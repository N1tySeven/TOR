"""Independent e-GP, DBD and RSS tasks. MinIO is the only cross-DAG handoff."""
from __future__ import annotations
import argparse
import csv
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
from zoneinfo import ZoneInfo

repo = Path(__file__).absolute().parent.parent
sys.path[:0] = [str(repo), str(repo / "DBD"), str(repo / "DBD" / "src")]
from pipeline_runner import Batch, collect_catalog, resolve_catalog_batch, clean_csv
from split_handoff import HandoffStore, publish
from split_storage import resolve
import identifier_registry as identifiers
from EGP.batch_file_pipeline.catalog_update import mark_published


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, sort_keys=True, indent=2), encoding="utf-8")
    tmp.replace(path)


def config():
    mode = os.environ["SPLIT_MODE"]
    name = os.environ["SPLIT_NAMESPACE"]
    target = resolve(mode, name)
    client = target.client()
    root = Path(os.environ["PIPELINE_RUNTIME"]) / "split-dags"
    if mode == "live":
        # Never reuse receipts/pins from the former Docker-only live storage.
        root = root / "silo" / hashlib.sha256(target.endpoint.encode()).hexdigest()[:16]
    root = root / name
    run = os.environ["SPLIT_RUN_ID"]
    if not run:
        raise ValueError("Missing split run ID")
    day = os.getenv("SPLIT_DAY") or datetime.fromisoformat(os.environ["SPLIT_RUN_AT"]).astimezone(
        ZoneInfo("Asia/Bangkok")).date().isoformat()
    day = date.fromisoformat(day).isoformat()
    return root, run, day, mode, HandoffStore(client, target.egp), client, target


def collect(root, run, day, mode, scenario):
    batch = Batch(root / "producer", "256910", day, 1)
    if mode == "live":
        return collect_catalog(batch, run)
    from EGP.batch_file_pipeline.test_cleaner import CleanerTest
    from EGP.batch_file_pipeline.test_catalog_update import CatalogFixture
    sample = CleanerTest()
    sample.setUp()
    try:
        catalog = CatalogFixture(sample.source)
        if scenario == "updated":
            catalog.snapshot["contracts"] = "2026-11-14"
            catalog.snapshot["bidders"] = "2026-11-14"
            catalog.overrides["contracts"] = ("0030", "0040")
            catalog.overrides["bidders"] = ("0234567890123", "0345678901234")
        elif scenario != "initial":
            raise ValueError("Unknown fixture scenario")
        result = collect_catalog(batch, run, catalog)
        print("SPLIT_FIXTURE_DOWNLOADS " + json.dumps(catalog.calls), flush=True)
        return result
    finally:
        sample.doCleanups()


def pin(root, consumer, run, store):
    key = hashlib.sha256(run.encode()).hexdigest()
    path = root / consumer / "pins" / (key + ".json")
    if path.exists():
        result = json.loads(path.read_text(encoding="utf-8"))
        if result["run_id"] != run:
            raise ValueError("Run pin mismatch")
        return result
    kind = identifiers.JP if consumer == "dbd" else identifiers.DEPT
    selection = identifiers.select(store, kind, root / consumer / "registry-inputs")
    if not selection["unique_count"]:
        print(f"SPLIT_NO_COMMITTED_INPUT: no identifiers of type {kind}", flush=True)
        return None
    result = {"run_id": run, "selection": selection}
    if consumer == "rss":
        with (Path(selection["directory"]) / "dept_code.csv").open(encoding="utf-8", newline="") as f:
            codes = [r["dept_code"] for r in csv.DictReader(f)]
        result["departments"] = sorted(c for c in codes if re.fullmatch(r"[0-9]{4,5}", c))
        result["unsupported_departments"] = sorted(set(codes) - set(result["departments"]))
        sub_selection = identifiers.select(store, identifiers.SUB, root / consumer / "registry-inputs")
        sub_departments = {}
        if sub_selection["unique_count"]:
            rel_path = Path(sub_selection["directory"]) / "relationships.csv"
            with rel_path.open(encoding="utf-8", newline="") as f:
                for r in csv.DictReader(f):
                    dept_code = r["dept_code"].strip()
                    sub_code = r["sub_dept_code"].strip()
                    if re.fullmatch(r"[A-Za-z]?[0-9]{4,20}", sub_code):
                        sub_departments.setdefault(dept_code, set()).add(sub_code)
            result["sub_selection"] = sub_selection
            result["sub_departments"] = {k: sorted(v) for k, v in sub_departments.items()}
        else:
            result["sub_selection"] = None
            result["sub_departments"] = {}
    write_json(path, result)
    print(f"REGISTRY_PIN consumer={consumer} type={kind} ids={selection['unique_count']}"
          f" contributions={len(selection['contributions'])}", flush=True)
    return result


def read_pin(root, consumer, run):
    path = root / consumer / "pins" / (hashlib.sha256(run.encode()).hexdigest() + ".json")
    result = json.loads(path.read_text(encoding="utf-8"))
    if result["run_id"] != run:
        raise ValueError("Run pin mismatch")
    return result, path


def fixture_dbd_context():
    from unittest.mock import patch
    from contextlib import ExitStack
    from dbd_pipeline import collection
    original = collection.collect_one
    def fake_fetch(tax):
        if tax == "0000000000001":
            raise ValueError("No exact company match")
        profile = {"jpNo": tax, "jpName": "บริษัทจำลอง " + tax[-2:], "jpTypeCode": "5",
                   "capAmt": 100000, "regDate": "2020-01-01"}
        return {"contents": [profile], "details": {"profile": profile, "committees": [
            {"firstName": "ตัวอย่าง", "lastName": "ทดสอบ", "cmtSeq": 1}],
            "sign_committees": [{"signDescription": "เงื่อนไขจำลอง", "signSeq": 1}]}}
    def fake_pdf(raw, directory):
        (directory / "profile.pdf").write_bytes(b"%PDF-1.4\n% split synthetic fixture\n%%EOF\n")
    def collect_one(state, path, day, tax, renderer=None, input_source=None):
        return original(state, path, day, tax, fetcher=fake_fetch, renderer=fake_pdf, input_source=input_source)
    stack = ExitStack()
    stack.enter_context(patch.object(collection, "collect_one", collect_one))
    stack.enter_context(patch.object(collection, "_shared_renderer_factory", lambda: nullcontext(None)))
    return stack


@dataclass(frozen=True)
class RegistryBatch:
    runtime: Path
    date: str
    limit: int
    revision: str
    clean: Path

    @property
    def dbd(self):
        return self.runtime / "dbd" / "common-identifiers" / "revisions" / self.revision / f"{self.date}-limit{self.limit}"
    @property
    def observations(self):
        return self.dbd / "observations"
    @property
    def summary(self):
        return self.observations / "fetch-summary.json"
    @property
    def ready(self):
        return self.dbd / "fetch-ready.json"
    @property
    def registry(self):
        return self.runtime / "dbd" / "registry.sqlite3"


def process_dbd(root, run, day, mode, store, target, limit, batch_size=100, stage="legacy"):
    from dbd_pipeline.storage import sink_for
    from dbd_round import deliver_round, fetch_round, publish_round
    from pipeline_runner import check_dbd_bucket, minio_config
    if not ((mode == "fixture" and target.endpoint == "minio:9000"
             and target.dbd.startswith("dbd-split-test-fixture-"))
            or (mode == "live" and target.dbd == "dbd-raw")):
        raise ValueError("Unexpected DBD destination")
    if limit < 0 or not 1 <= batch_size <= 1000:
        raise ValueError("Invalid DBD limits")
    chosen, path = read_pin(root, "dbd", run)
    selected = chosen["selection"]
    batch = RegistryBatch(root / "dbd", day, limit, selected["selection_id"], Path(selected["directory"]))
    sink = None
    if stage != "fetch":
        sink = sink_for(minio_config(batch, target.dbd, target=target))
        check_dbd_bucket(sink, target.dbd)
    if mode == "live" and stage != "publish":
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            os.environ["DBD_PDF_BROWSER"] = p.chromium.executable_path
    with fixture_dbd_context() if mode == "fixture" else nullcontext():
        if stage == "fetch":
            delivery = fetch_round(batch, batch_size, delay=0 if mode == "fixture" else 0.5)
        elif stage == "publish":
            delivery = publish_round(batch, batch_size, sink)
        else:
            delivery = deliver_round(batch, batch_size, sink, delay=0 if mode == "fixture" else 1)
    summary = json.loads(batch.summary.read_text(encoding="utf-8"))
    result = {"day": day, "selection_id": batch.revision, "processed": summary["processed"],
              "skipped": summary.get("skipped_no_exact_match", 0),
              "not_found": summary.get("not_found"), "ambiguous_match": summary.get("ambiguous_match"),
              "profile_not_found": summary.get("profile_not_found", 0),
              **delivery}
    write_json(path.with_name(path.stem + ("-fetch-result.json" if stage == "fetch" else "-result.json")), result)
    print("SPLIT_DBD_RESULT " + json.dumps(result), flush=True)


def rss_jobs(day, start, departments, types, done, daily_limit, history_limit, *, newest_first=False):
    today, first = date.fromisoformat(day), date.fromisoformat(start)
    if first > today or not 1 <= daily_limit <= 10000 or not 0 <= history_limit <= 10000:
        raise ValueError("Invalid historical start or test query limits")
    jobs = [(day, dept, kind) for dept in sorted(set(departments)) for kind in types
            if (day, dept, kind) not in done][:daily_limit]
    historical = []
    if newest_first:
        cur = today - timedelta(days=1)
        while cur >= first and len(historical) < history_limit:
            old = cur.isoformat()
            for dept in sorted(set(departments)):
                for kind in types:
                    if (old, dept, kind) not in done and len(historical) < history_limit:
                        historical.append((old, dept, kind))
            cur -= timedelta(days=1)
    else:
        while first < today and len(historical) < history_limit:
            old = first.isoformat()
            for dept in sorted(set(departments)):
                for kind in types:
                    if (old, dept, kind) not in done and len(historical) < history_limit:
                        historical.append((old, dept, kind))
            first += timedelta(days=1)
    return jobs + historical


def rss_selected_departments(pinned, requested):
    """Narrow a manual RSS run without admitting codes absent from the Registry."""
    if not requested:
        return pinned
    values = requested.split(",")
    if (len(values) != len(set(values)) or not all(re.fullmatch(r"[0-9]{4,5}", d) for d in values)
            or not set(values).issubset(pinned)):
        raise ValueError("RSS department filter must contain distinct pinned numeric DeptCodes")
    return sorted(values)


def process_rss(root, run, day, mode, client, bucket, start, daily_limit, history_limit,
                requested_departments=""):
    chosen, path = read_pin(root, "rss", run)
    if not chosen["departments"]:
        raise ValueError("No valid numeric DeptCode in handoffs")
    selected = chosen["selection"]
    local = Path(selected["directory"])
    from EGP.batch_file_pipeline.cleaner import digest
    if digest(local / "dept_code.csv") != selected["files"]["dept_code.csv"]["sha256"]:
        raise ValueError("Pinned DeptCode Registry SHA mismatch")
    with (local / "dept_code.csv").open(encoding="utf-8", newline="") as f:
        actual = sorted(r["dept_code"] for r in csv.DictReader(f) if re.fullmatch(r"[0-9]{4,5}", r["dept_code"]))
    if actual != chosen["departments"]:
        raise ValueError("Pinned DeptCode Registry values changed")
    departments = rss_selected_departments(chosen["departments"], requested_departments)
    sub_selection = chosen.get("sub_selection")
    if sub_selection:
        rel_path = Path(sub_selection["directory"]) / "relationships.csv"
        if digest(rel_path) != sub_selection["files"]["relationships.csv"]["sha256"]:
            raise ValueError("Pinned SubDeptCode Registry SHA mismatch")
    root_rss = root / "rss"
    bas = root_rss / "history-start.json"
    if bas.exists():
        old = json.loads(bas.read_text(encoding="utf-8"))["start"]
        start = min(old, start) if start else old
    else:
        start = start or day
    write_json(bas, {"start": start})
    # The queue records verified collection, not just a successful feed response.
    with sqlite3.connect(root_rss / "work.sqlite3") as db:
        db.execute("create table if not exists completed(day text,dept text,type text,status text,report text,primary key(day,dept,type))")
        done = set(db.execute("select day,dept,type from completed"))
        jobs = rss_jobs(day, start, departments, ["15", "D0"], done, daily_limit, history_limit,
                        newest_first=True)
        sys.path.insert(0, os.environ["PIPELINE_RSS_SOURCE"])
        from rss_pipeline.run import Fixtures, Live, execute, MinioStorageSink
        from rss_pipeline.state import plan_queries
        class GapFixture(Fixtures):
            def feed(self, q):
                data = super().feed(q)
                return data.replace(b"<countbyday>1", b"<countbyday>3") if q["type"] == "15" else data
        source = (GapFixture() if mode == "fixture" and os.getenv("SPLIT_SCENARIO") == "updated"
                  else Fixtures() if mode == "fixture" else Live())
        sink = MinioStorageSink(client, bucket)
        reports = []
        subdepts_by_dept = chosen.get("sub_departments") or None
        cooldown_waits = 3 if mode == "live" else 0
        paused_resumable = False
        for query_day in dict.fromkeys(j[0] for j in jobs):
            group = [j for j in jobs if j[0] == query_day]
            queries = [plan_queries(d, [dept], [kind])[0] for d, dept, kind in group]
            report = execute(root_rss / "collector", queries, source, sink,
                             subdepts_by_dept=subdepts_by_dept,
                             max_cooldown_waits=cooldown_waits)
            reports.append({"day": query_day, "queries": len(group), "verified": report["verified"],
                            "status": report["status"], "source_coverage_complete": report["source_coverage_complete"],
                            "drilled_down_queries": report.get("drilled_down_queries", 0)})
            if not report["collection_complete"] or not report["published_to_minio"]:
                blockers = report.get("blocking_queries", [])
                if (not report.get("unverified")
                        and blockers
                        and all(b.get("status") in ("pending", "retry_wait") for b in blockers)):
                    paused_resumable = True
                    break
                raise ValueError(f"RSS partial coverage/download failure for {query_day}; resume from checkpoints")
            db.executemany("insert or replace into completed values(?,?,?,?,?)",
                           [(d, dept, kind, report["status"], report["run_id"]) for d, dept, kind in group])
            db.commit()
    result = {"day": day, "selection_id": selected["selection_id"], "departments": len(departments),
              "unsupported_departments": chosen["unsupported_departments"], "jobs": len(jobs), "reports": reports,
              "paused_resumable": paused_resumable}
    write_json(path.with_name(path.stem + "-result.json"), result)
    print("SPLIT_RSS_RESULT " + json.dumps(result), flush=True)
    if paused_resumable:
        sys.exit(99)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("step", choices=("collect", "clean", "publish-egp", "prepare-dbd", "dbd", "fetch-dbd", "publish-dbd",
                                    "prepare-rss", "rss"))
    step = p.parse_args().step
    root, run, day, mode, store, client, target = config()
    registry = identifiers.RegistryStore(client, target.registry)
    if step == "collect":
        collect(root, run, day, mode, os.getenv("SPLIT_SCENARIO", "initial"))
    elif step in ("clean", "publish-egp"):
        batch = resolve_catalog_batch(Batch(root / "producer", "256910", day, 1), run)
        if step == "clean":
            clean_csv(batch, False)
        else:
            store.ensure()
            result = publish(batch.clean, store)
            registry.ensure()
            for kind in identifiers.TYPES:
                report = identifiers.publish(registry, kind, "egp-batch", batch.month, batch.revision,
                                             identifiers.egp_observations(batch.clean, kind, store.bucket, result["prefix"]))
                print("REGISTRY_PUBLISH " + json.dumps({"type": kind, **report}), flush=True)
            mark_published(batch.runtime, run, result)
            print("SPLIT_EGP_RESULT " + json.dumps(result), flush=True)
    elif step.startswith("prepare-"):
        if pin(root, step.removeprefix("prepare-"), run, registry) is None:
            sys.exit(99)
    elif step in ("dbd", "fetch-dbd", "publish-dbd"):
        process_dbd(root, run, day, mode, registry, target, int(os.environ["SPLIT_DBD_LIMIT"]),
                    int(os.getenv("SPLIT_DBD_BATCH_SIZE", "100")),
                    stage={"dbd": "legacy", "fetch-dbd": "fetch", "publish-dbd": "publish"}[step])
    else:
        process_rss(root, run, day, mode, client, target.rss, os.getenv("SPLIT_BACKFILL_START", ""),
                    int(os.environ["SPLIT_RSS_DAILY_LIMIT"]), int(os.environ["SPLIT_RSS_HISTORY_LIMIT"]),
                    os.getenv("SPLIT_RSS_DEPARTMENTS", ""))


def run_entrypoint(entrypoint, step):
    try:
        entrypoint()
    except Exception as exc:
        import requests
        status = getattr(getattr(exc, 'response', None), 'status_code', None)
        if step == 'fetch-dbd' and isinstance(exc, requests.HTTPError) and status in (401, 403, 429):
            print(f'DBD_ACCESS_STOP http_status={status}; no automatic task retry', file=sys.stderr, flush=True)
            raise SystemExit(77) from exc
        raise


if __name__ == "__main__":
    run_entrypoint(main, sys.argv[1] if len(sys.argv) > 1 else '')
