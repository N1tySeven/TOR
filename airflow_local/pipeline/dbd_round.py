"""DBD-only split pipeline. One frozen selection, multiple raw batches, one snapshot."""
import hashlib
import json
import time
from contextlib import ExitStack


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".json.tmp")
    temp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    temp.replace(path)


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def collect_with_transport_retry(collection, state, output, day, tax, **kwargs):
    """Retry transient transport failures only; leave checkpointing to the caller."""
    for attempt in range(4):  # initial request plus three retries
        try:
            return collection.collect_one(state, output, day, tax, **kwargs)
        except Exception as exc:
            category, status, retryable = collection.classify_exception(exc)
            if not (retryable and category in ("transport_error", "profile_not_found")) or attempt == 3:
                raise
            wait = 2 * (2 ** attempt)
            label = "DBD_PROFILE_404_RETRY" if category == "profile_not_found" else "DBD_TRANSPORT_RETRY"
            print(f"{label} tax_id={tax} retry={attempt + 1}/3 "
                  f"wait_seconds={wait} http_status={status}", flush=True)
            time.sleep(wait)


def dbd_groups(batch, size, *, delay=1, trust_checkpoint=False, allow_fetch=True):
    from dbd_pipeline import collection
    from dbd_pipeline.inputs import read_input_ids, build_input_provenance, write_input_manifest
    from dbd_pipeline.registry_input import write_no_match_trace
    from dbd_pipeline.state import State
    from dbd_pipeline.storage import materialize
    from pipeline_runner import catalog_dbd_history

    if not 1 <= size <= 1000 or batch.limit < 0:
        raise ValueError("Invalid DBD batch size or record limit")
    csv_path = batch.clean / "jp_no.csv"
    manifest = batch.clean / "manifest.json"
    ids, report = read_input_ids(csv_path)
    source = build_input_provenance(csv_path, batch.date, ids, report, input_manifest=manifest)
    if source["registry_selection_id"] != batch.revision:
        raise ValueError("Registry revision changed")
    plan = batch.dbd / "round.json"
    state = State(batch.registry)
    identity = dict(day=batch.date, limit=batch.limit, size=size, source=source["registry_manifest_sha256"])
    if plan.exists():
        frozen = read(plan)
        taxes = frozen["ids"]
        if (frozen["identity"] != identity or taxes != sorted(set(taxes))
                or not set(taxes).issubset(ids)
                or frozen["sha256"] != hashlib.sha256("\n".join(taxes).encode()).hexdigest()):
            raise ValueError("DBD round changed; resume using original inputs and batch size")
    else:
        if batch.dbd.exists() and any(batch.dbd.iterdir()):
            raise ValueError("Legacy DBD round has no frozen selection; inspect before retry")
        excluded = catalog_dbd_history(batch)
        state.register(ids, str(csv_path) + "#sha256=" + source["source_file_sha256"])
        taxes = sorted(set(state.select("new")).intersection(ids) - excluded)[:batch.limit or None]
        save(plan, dict(identity=identity, ids=taxes,
                        sha256=hashlib.sha256("\n".join(taxes).encode()).hexdigest()))
    source = write_input_manifest(batch.observations, source)
    misses = {}
    for offset in range(0, len(taxes), size):
        checkpoint = batch.dbd / "groups" / f"{offset}.json"
        group = taxes[offset:offset+size]
        outcomes = read(checkpoint) if checkpoint.exists() else {}
        if not set(outcomes).issubset(group):
            raise ValueError("Checkpoint outside frozen group")
        if not allow_fetch and set(outcomes) != set(group):
            raise ValueError('Publish-only checkpoint incomplete; refusing fetch')
        paths = []
        renderer = None
        with ExitStack() as stack:
            for tax in group:
                previous = outcomes.get(tax)
                if trust_checkpoint and previous in ("not_found", "ambiguous_match", "profile_not_found"):
                    misses[tax] = previous
                    continue
                if trust_checkpoint and previous is not None:
                    import re
                    if not isinstance(previous, str) or not re.fullmatch(r"[a-f0-9]{32}", previous):
                        raise ValueError("Invalid checkpoint observation ID")
                    path = batch.observations / batch.date / tax / previous / "manifest.json"
                    if not path.is_file():
                        raise ValueError("Missing completed observation; refusing duplicate fetch")
                    paths.append(path)
                    continue
                found = list((batch.observations / batch.date / tax).glob("*/manifest.json"))
                if found:
                    if len(found) != 1:
                        raise ValueError("Multiple observations for one DBD ID")
                    path = found[0]
                    record, _ = materialize(path, batch.date)
                    meta = record.source_metadata
                    if (meta.get("source_input") != source or record.run_id != path.parent.name
                            or previous not in (None, record.run_id)):
                        raise ValueError("Observation does not match checkpoint")
                    if not state.observed(str(path.parent)):
                        state.success(tax, meta["content_hash"], record.retrieved_at,
                                      str(path.parent), meta["profile_hash"])
                    paths.append(path)
                    outcomes[tax] = record.run_id
                elif previous in ("not_found", "ambiguous_match", "profile_not_found"):
                    misses[tax] = previous
                elif previous or state.latest(tax):
                    raise ValueError("Missing completed observation; refusing duplicate fetch")
                else:
                    if not allow_fetch:
                        raise ValueError('Publish-only observation missing; refusing fetch')
                    if renderer is None:
                        renderer = stack.enter_context(collection._shared_renderer_factory())
                    try:
                        _, directory = collect_with_transport_retry(
                            collection, state, batch.observations, batch.date, tax,
                            renderer=renderer, input_source=source)
                    except Exception as exc:
                        category, status, retryable = collection.classify_exception(exc)
                        if isinstance(exc, ValueError) and str(exc) == "Ambiguous company match":
                            category = "ambiguous_match"
                        state.failure(tax, type(exc).__name__, category, status, retryable)
                        if category not in ("no_exact_match", "ambiguous_match", "profile_not_found"):
                            raise
                        outcomes[tax] = misses[tax] = ("not_found" if category == "no_exact_match"
                                                       else category)
                        if category == "profile_not_found":
                            print(f"DBD_PROFILE_NOT_FOUND tax_id={tax} http_status=404", flush=True)
                    else:
                        outcomes[tax] = directory.name
                        paths.append(directory / "manifest.json")
                    save(checkpoint, outcomes)
                    if delay:
                        time.sleep(delay)
        save(checkpoint, outcomes)
        yield paths
    search_misses = {tax: status for tax, status in misses.items() if status != "profile_not_found"}
    profile_misses = {tax: status for tax, status in misses.items() if status == "profile_not_found"}
    if search_misses:
        write_no_match_trace(manifest, search_misses, batch.observations / batch.date / "no-exact-match-round.csv",
                             source["registry_manifest_sha256"], statuses=search_misses)
    if profile_misses:
        write_no_match_trace(manifest, profile_misses, batch.observations / batch.date / "profile-not-found-round.csv",
                             source["registry_manifest_sha256"], statuses=profile_misses)
    save(batch.dbd / "checkpoint.json", dict(date=batch.date, completed_tax_ids=taxes,
                                             no_match_tax_ids=sorted(search_misses), lookup_status=misses,
                                             profile_not_found_tax_ids=sorted(profile_misses)))
    save(batch.summary, dict(date=batch.date, total=len(taxes), processed=len(taxes), completed=True,
                             failed=0, stopped_reason=None, skipped_no_exact_match=len(search_misses),
                             ambiguous_match=list(misses.values()).count("ambiguous_match"),
                             not_found=list(misses.values()).count("not_found"),
                             profile_not_found=len(profile_misses)))


def fetch_round(batch, size, *, delay=1):
    marker = batch.dbd / "ingestion-complete.json"
    if marker.exists():
        receipt = read(marker)
        if (receipt.get("status") != "published" or receipt.get("catalog_revision") != batch.revision
                or receipt.get("date") != batch.date or not batch.summary.exists()):
            raise ValueError("Invalid DBD delivery marker")
        return read(batch.summary)
    for _ in dbd_groups(batch, size, delay=delay, trust_checkpoint=True):
        pass
    return read(batch.summary)


def publish_round(batch, size, sink, *, audit_raw=False):
    from dbd_pipeline.storage import materialize
    from dbd_receipt_proofs import verified_references, require_sqlite_verification
    marker = batch.dbd / "ingestion-complete.json"
    plan_path = batch.dbd / "cleanup-plan.json"
    if not batch.summary.exists() or not read(batch.summary).get("completed"):
        raise ValueError("DBD fetch must complete before publishing")
    if not marker.exists():
        result = deliver_round(batch, size, sink, delay=0, audit_raw=audit_raw, allow_fetch=False)
    else:
        receipt = read(marker)
        if (receipt.get("status") != "published" or receipt.get("catalog_revision") != batch.revision
                or receipt.get("date") != batch.date):
            raise ValueError("Invalid DBD delivery marker")
        count = sum(len(read(p)) for p in (batch.dbd / "raw-receipts").glob("*.json"))
        result = dict(status="already_stored", records=count, bucket=sink.bucket)
    scope, verified_refs = verified_references(batch, size, sink, validate_completed_receipt)
    require_sqlite_verification(batch, scope, verified_refs)
    if len(verified_refs) != result['records']:
        raise ValueError('Cleanup verified membership mismatch')
    if not plan_path.exists():
        manifests = sorted((batch.observations / batch.date).glob("*/*/manifest.json"))
        refs = {}
        for receipt in (batch.dbd / "raw-receipts").glob("*.json"):
            refs.update(read(receipt))
        if len(manifests) != len(refs) or len(refs) != result["records"]:
            raise ValueError("Cleanup membership mismatch")
        targets = []
        for manifest in manifests:
            if audit_raw:
                record, _ = materialize(manifest, batch.date)
                if not sink.verify_record(record).valid:
                    raise ValueError("Cleanup requires verified raw record")
            tax, run = manifest.parent.parent.name, manifest.parent.name
            ref = verified_refs.get(run)
            if not ref or ref.get('tax_id') != tax:
                raise ValueError('Cleanup requires verified receipt membership')
            targets.append({"tax": tax, "run": run,
                            "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()})
        save(plan_path, {"date": batch.date, "revision": batch.revision, "targets": targets})
    plan = read(plan_path)
    if plan.get("date") != batch.date or plan.get("revision") != batch.revision:
        raise ValueError("Cleanup plan identity mismatch")
    refs = {}
    for receipt in (batch.dbd / "raw-receipts").glob("*.json"):
        refs.update(read(receipt))
    if (len(plan["targets"]) != result["records"] or len(refs) != result["records"]
            or {item["run"] for item in plan["targets"]} != set(refs)):
        raise ValueError("Cleanup plan and receipts differ")
    import re
    base = (batch.observations / batch.date).resolve()
    for item in plan["targets"]:
        tax, run = item["tax"], item["run"]
        if not re.fullmatch(r"[0-9]{13}", tax) or not re.fullmatch(r"[a-f0-9]{32}", run):
            raise ValueError("Unsafe cleanup identity")
        if refs[run].get("tax_id") != tax or refs[run].get("raw_bucket") != sink.bucket:
            raise ValueError("Cleanup receipt identity mismatch")
        folder = base / tax / run
        if folder.is_symlink() or folder.parent.is_symlink() or folder.resolve() != folder:
            raise ValueError("Unsafe cleanup path")
        manifest = folder / "manifest.json"
        if hashlib.sha256(manifest.read_bytes()).hexdigest() != item["manifest_sha256"]:
            raise ValueError("Cleanup manifest changed")
        for name in ("raw.json", "company.json", "profile.pdf"):
            path = folder / name
            if path.is_symlink():
                raise ValueError("Unsafe cleanup file")
            path.unlink(missing_ok=True)
    save(batch.dbd / "cleanup-complete.json",
         {"date": batch.date, "revision": batch.revision, "records": len(plan["targets"])})
    return result


def validate_completed_receipt(batch, paths, refs, bucket):
    """Validate receipt identity using small observation manifests, never raw/PDF bytes.

    A valid receipt attests the earlier batch check, not current remote availability.
    Recompute the record version from recorded hashes + observation metadata only.
    """
    import re
    from core.models import build_record_version_id
    if not isinstance(refs, dict) or set(refs) != {p.parent.name for p in paths}:
        raise ValueError('Raw group membership mismatch')
    for path in paths:
        encoded=path.read_bytes()
        meta=json.loads(encoded)
        tax,run=path.parent.parent.name,path.parent.name
        if (meta.get('tax_id')!=tax or meta.get('observation_id')!=run
                or meta.get('date')!=batch.date or meta.get('schema_version')!='dbd-observation-v1'
                or not re.fullmatch(r'[0-9]{13}',tax) or not re.fullmatch(r'[a-f0-9]{32}',run)
                or set(meta.get('files',{}))!={'raw.json','company.json','profile.pdf'}):
            raise ValueError('Completed observation identity mismatch')
        hashes={**meta['files'],'observation.json':hashlib.sha256(encoded).hexdigest()}
        if any(not isinstance(v,str) or not re.fullmatch(r'[a-f0-9]{64}',v) for v in hashes.values()):
            raise ValueError('Invalid completed artifact hash')
        version=build_record_version_id('dbd-datawarehouse',tax,'dbd-bundle-v1',hashes.items())
        key=f'raw/dbd-datawarehouse/{batch.date}/{tax}/{version}/record-manifest.json'
        ref=refs.get(run,{})
        if (ref.get('raw_bucket')!=bucket or ref.get('tax_id')!=tax
                or ref.get('raw_manifest_key')!=key or ref.get('raw_sha256')!=meta['files']['raw.json']
                or ref.get('source_input')!=meta.get('source_input')):
            raise ValueError('Raw receipt identity/hash mismatch')


def deliver_round(batch, size, sink, *, delay=1, audit_raw=False, allow_fetch=True):
    from dbd_pipeline.storage import materialize, publish_raw
    from dbd_pipeline.sqlite_export import import_observations
    from dbd_pipeline.structured_snapshot import publish_daily
    from pipeline_runner import record_dbd_delivery, successful_bundles
    from dbd_receipt_proofs import (context, attest, record_sqlite_verification,
                                    verified_references, require_sqlite_verification)

    marker = batch.dbd / "ingestion-complete.json"
    if marker.exists():
        receipt = read(marker)
        if (receipt["status"] != "published" or receipt["catalog_revision"] != batch.revision
                or receipt["date"] != batch.date):
            raise ValueError("Invalid DBD receipt")
        scope, refs = verified_references(batch, size, sink, validate_completed_receipt)
        require_sqlite_verification(batch, scope, refs)
        return dict(status="already_stored", records=len(successful_bundles(batch)), bucket=sink.bucket)

    cfg = dict(output=batch.observations, structured_output=batch.dbd / "structured",
               state=batch.dbd / "ingest-state.sqlite3", storage={"bucket": sink.bucket})
    references = {}
    scope = context(batch, size, sink) if (batch.dbd/'round.json').exists() else None
    for number, paths in enumerate(dbd_groups(batch, size, delay=delay, trust_checkpoint=True,
                                             allow_fetch=allow_fetch), 1):
        if scope is None:
            scope = context(batch, size, sink)
        receipt = batch.dbd / "raw-receipts" / f"{number:08}.json"
        reused = receipt.exists()
        if reused:
            refs = read(receipt)
            validate_completed_receipt(batch, paths, refs, sink.bucket)
        elif paths:
            # Validate the full local group before publishing any records.
            for path in paths:
                materialize(path, batch.date)
            failed, refs, _ = publish_raw(cfg, paths, sink)
            if failed:
                raise RuntimeError(f"Raw DBD group {number} not verified; resume same round")
        else:
            refs = {}
        if set(refs) != {p.parent.name for p in paths}:
            raise ValueError("Raw group membership mismatch")
        for p in paths:
            ref = refs[p.parent.name]
            if (ref["raw_bucket"] != sink.bucket or ref["tax_id"] != p.parent.parent.name
                    or ref["raw_sha256"] != read(p)["files"]["raw.json"]):
                raise ValueError("Raw receipt mismatch")
        if not reused:
            save(receipt, refs)
        # Sidecar binds the unchanged legacy receipt to this destination/round.
        # Adopting a legacy receipt never claims a fresh remote verification.
        attest(batch, number, receipt, refs, scope, fresh=not reused)
        references.update(refs)
        label = "DBD_RAW_CHECKPOINT_REUSED" if reused else "DBD_RAW_VERIFIED"
        print(f"{label} batch={number} records={len(refs)} total={len(references)}", flush=True)

    if scope is None:
        scope = context(batch, size, sink)
    manifests = successful_bundles(batch)
    if len(manifests) != len(references) or {p.parent.name for p in manifests} != set(references):
        raise ValueError("DBD round membership mismatch")
    if manifests:
        if audit_raw:
            # Explicit audit is retained, but is not repeated on normal resume.
            for index, path in enumerate(manifests, 1):
                record, _ = materialize(path, batch.date)
                ref = references.get(record.run_id)
                if not ref or ref.get('tax_id') != record.source_record_id or not sink.verify_record(record).valid:
                    raise ValueError(f"Raw verification gate failed: {record.source_record_id} run={record.run_id}")
                if index % 100 == 0 or index == len(manifests):
                    print(f"DBD_RAW_GATE_VERIFIED records={index}/{len(manifests)}", flush=True)
        else:
            print(f'DBD_RAW_GATE_RECEIPTS_VALIDATED records={len(references)} remote_rechecks=0', flush=True)
        if not batch.ready.exists():
            import_observations(batch.observations, cfg["structured_output"], batch.date,
                                [p.parent for p in manifests])
            save(batch.ready, {"successful_bundles": len(manifests)})
        result = publish_daily(cfg, batch.date, sink, references)
        record_sqlite_verification(batch, scope, references, result)
        print("DBD_SQLITE_VERIFIED " + json.dumps(result), flush=True)
    record_dbd_delivery(batch)
    return dict(status="published" if manifests else "empty", records=len(manifests), bucket=sink.bucket)

