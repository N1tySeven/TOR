"""Serial collection with completed observation bundles and content history."""
import hashlib
import json
import re
import sqlite3
import time
import uuid
from collections import Counter
from pathlib import Path
from datetime import datetime, timedelta, timezone
from .normalization import normalize, fingerprint, canonical, profile_hash
from .sqlite_export import import_observations
from .state import now


def classify_exception(exc):
    """Return (category, HTTP status, retryable) without persisting secrets."""
    status = getattr(getattr(exc, 'response', None), 'status_code', None)
    from dbd_search import ProfileNotFoundError
    if isinstance(exc, ProfileNotFoundError):
        return 'profile_not_found', status or 404, True
    if status == 429:
        return 'rate_limited', status, True
    if status in (401, 403):
        return 'blocked', status, False
    if status is not None and 500 <= status <= 599:
        return 'transport_error', status, True
    message = str(exc).lower()
    if isinstance(exc, ValueError):
        if 'no exact company match' in message:
            return 'no_exact_match', status, False
        if 'missing company type code' in message:
            return 'validation_error', status, False
        return 'validation_error', status, False
    try:
        import requests
        if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
            return 'transport_error', status, True
    except ImportError:
        pass
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return 'transport_error', status, True
    if 'playwright' in type(exc).__module__.lower() or 'browser' in message:
        return 'renderer_error', status, True
    return 'unexpected_error', status, False

def day(value=None):
    value = value or datetime.now(timezone(timedelta(hours=7))).date().isoformat()
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', value): raise ValueError('Date must be YYYY-MM-DD')
    datetime.strptime(value, '%Y-%m-%d')
    return value

def sync(state, path, limit=0):
    path = Path(path).resolve()
    # Read-only source; provenance identifies the imported database bytes.
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if path.suffix.lower() == '.csv':
        from .inputs import read_csv_ids
        values, report = read_csv_ids(path, limit=limit)
        state.register(values, str(path) + '#sha256=' + digest)
        return report
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
    try:
        tables = {
            row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if 'projects' in tables:
            from .inputs import read_input_ids
            values, report = read_input_ids(path, limit=limit)
            state.register(values, str(path) + '#sha256=' + digest)
            return report
        if limit:
            raise ValueError('Input row limit is only supported for CSV or EGP SQLite files')
        if 'successful_tax_ids' in tables:
            source_table = 'successful_tax_ids'
        elif 'bidders' in tables:
            source_table = 'bidders'
        else:
            raise ValueError('SQLite input must contain successful_tax_ids or bidders table')
        rows = db.execute(
            f'SELECT tax_id FROM {source_table} WHERE tax_id IS NOT NULL'
        ).fetchall()
    finally:
        db.close()
    values, rejected = set(), 0
    for row in rows:
        tax = re.sub(r'[\s-]', '', str(row[0]))
        if re.fullmatch(r'[0-9]{13}', tax): values.add(tax)
        else: rejected += 1
    state.register(sorted(values), str(path) + '#sha256=' + digest)
    return {'valid': len(values), 'rejected': rejected}

def fetch_raw(tax):
    from dbd_search import search_company, fetch_company_details
    raw = search_company(tax)
    if (not isinstance(raw, dict) or not isinstance(raw.get('contents'), list)
            or any(not isinstance(r, dict) or not r.get('jpNo') for r in raw['contents'])):
        raise ValueError('Invalid company search response')
    matches = [r for r in raw['contents'] if r.get('jpNo') == tax]
    if not matches: raise ValueError('No exact company match')
    if len(matches) > 1: raise ValueError('Ambiguous company match')
    code = matches[0].get('jpTypeCode')
    if code is None: raise ValueError('Missing company type code')
    raw['details'] = fetch_company_details(tax, jp_type_code=str(code))
    return raw

def render_pdf(raw, directory):
    from dbd_search import render_printable_html
    from html_to_pdf import convert_html_to_pdf
    html = directory / 'profile.html'
    html.write_text(render_printable_html(raw), encoding='utf-8')
    convert_html_to_pdf(html, directory / 'profile.pdf')
    html.unlink()

def collect_one(state, root, date, tax, fetcher=fetch_raw, renderer=render_pdf,
                input_source=None):
    raw = fetcher(tax)
    normalized = normalize(raw, tax)
    digest = fingerprint(normalized)
    previous = state.latest(tax)
    checked = now()
    observation = uuid.uuid4().hex
    directory = root / date / tax / observation
    directory.mkdir(parents=True)
    (directory / 'raw.json').write_text(canonical(raw), encoding='utf-8')
    (directory / 'company.json').write_text(canonical(normalized), encoding='utf-8')
    renderer(raw, directory)
    pdf = directory / 'profile.pdf'
    if not pdf.is_file(): raise ValueError('Invalid PDF output')
    with pdf.open('rb') as stream:
        if stream.read(5) != b'%PDF-': raise ValueError('Invalid PDF output')
    files = {}
    for name in ('raw.json', 'company.json', 'profile.pdf'):
        with (directory / name).open('rb') as stream:
            files[name] = hashlib.file_digest(stream, 'sha256').hexdigest()
    manifest = {'schema_version': 'dbd-observation-v1', 'tax_id': tax, 'date': date,
                'checked_at': checked, 'observation_id': observation, 'content_hash': digest,
                'previous_hash': previous, 'files': files}
    if input_source is not None:
        manifest['source_input'] = input_source
    # Manifest is published last. Partial bundles are never ingested.
    pending = directory / 'manifest.json.tmp'
    pending.write_text(canonical(manifest), encoding='utf-8')
    pending.replace(directory / 'manifest.json')
    status = state.success(
        tax, digest, checked, str(directory),
        profile_hash(raw['details']['profile']),
    )
    return status, directory

def _manifest_paths(output, date):
    """Return only recoverable bundles from the active observation date."""
    return sorted((output / date).glob('*/*/manifest.json'))

def fetch(cfg, state, date, mode='new', limit=0, tax_id=None, days=30,
          batch_size=0, checkpoint=None, max_retries=0, backoff_base=1.0,
          input_limit=0, input_manifest=None):
    from .inputs import build_input_provenance, read_input_ids, write_input_manifest

    verified_input = None
    if input_manifest is not None:
        if tax_id or input_limit or cfg['database'].name != 'jp_no.csv':
            raise ValueError('Use --input-manifest with jp_no.csv and --limit, not --input-limit or --tax-id')
        source_ids, report = read_input_ids(cfg['database'])
        verified_input = build_input_provenance(
            cfg['database'], date, source_ids, report, input_manifest=input_manifest)
        if verified_input['source_type'] == 'common_identifier_registry':
            from .registry_input import verify_registry_input
            verify_registry_input(input_manifest, verified_input['registry_manifest_sha256'])
        else:
            from .no_match_trace import verify_trace_sources
            verify_trace_sources(input_manifest, verified_input['egp_manifest_sha256'])
        state.register(source_ids, str(cfg['database'].resolve()) +
                       '#sha256=' + verified_input['source_file_sha256'])
        sync_report = report
    else:
        sync_report = sync(state, cfg['database'], limit=input_limit)
    print('SYNC ' + json.dumps(sync_report))
    # Recover a process exit between publishing the manifest and committing SQLite.
    from .storage import materialize
    for path in _manifest_paths(cfg['output'], date):
        if state.observed(str(path.parent)): continue
        record, _ = materialize(path, day(path.parents[2].name))
        state.success(record.source_record_id, record.source_metadata['content_hash'],
                      record.retrieved_at, str(path.parent),
                      record.source_metadata.get('profile_hash'))
    taxes = state.select(mode, days)
    input_source = None
    if cfg['database'].suffix.lower() in {'.csv', '.sqlite', '.sqlite3', '.db'}:
        if verified_input is None:
            source_ids, report = read_input_ids(cfg['database'], limit=input_limit)
        if not tax_id:
            input_source = write_input_manifest(
                cfg['output'],
                verified_input or build_input_provenance(cfg['database'], date, source_ids, report),
            )
        selected = set(source_ids)
        taxes = [tax for tax in taxes if tax in selected]
    if tax_id:
        if not re.fullmatch(r'[0-9]{13}', tax_id): raise ValueError('Invalid tax ID')
        state.register([tax_id], 'manual')
        taxes = [tax_id]
    # The catalog runner supplies only definitive misses from verified deliveries
    # of the same immutable revision. Legacy/new/manual callers are unchanged.
    if mode == 'new' and verified_input is not None and cfg.get('skip_exact_miss_ids'):
        excluded = set(cfg['skip_exact_miss_ids'])
        taxes = [tax for tax in taxes if tax not in excluded]
    if limit: taxes = taxes[:limit]
    if not taxes:
        print('No companies selected.')
        return 0
    if batch_size or verified_input is not None:
        batch_size = batch_size or 25
        batch_suffix = ('-' + (verified_input.get('registry_selection_id') or verified_input['egp_source_batch'])
                        if verified_input else '')
        checkpoint = Path(checkpoint) if checkpoint else (
            Path(cfg['state']).parent / 'checkpoints' / f'{date}-{mode}{batch_suffix}.json')
        # A successful item leaves mode=new, so the next invocation would
        # otherwise produce a smaller selection and reject its own checkpoint.
        # Restore the original selection from the checkpoint's completed IDs.
        if checkpoint.is_file():
            saved = json.loads(checkpoint.read_text(encoding='utf-8'))
            if saved.get('date') == date:
                taxes = sorted(set(taxes).union(saved.get('completed_tax_ids', [])))
        result = run_batches(cfg, state, date, taxes, batch_size, checkpoint,
                             max_retries=max_retries, backoff_base=backoff_base,
                             input_source=input_source)
        if verified_input is not None and checkpoint.is_file():
            progress = json.loads(checkpoint.read_text(encoding='utf-8'))
            report_path = Path(cfg['output']) / date / (
                'no-exact-match-' + progress['selection_hash'][:16] + '.csv')
            if verified_input['source_type'] == 'common_identifier_registry':
                from .registry_input import write_no_match_trace
                upstream = verified_input['registry_manifest_sha256']
            else:
                from .no_match_trace import write_no_match_trace
                upstream = verified_input['egp_manifest_sha256']
            trace = write_no_match_trace(input_manifest, progress['no_match_tax_ids'], report_path,
                                         manifest_sha=upstream)
            print('DBD_NO_MATCH_TRACE ' + json.dumps(trace, ensure_ascii=False), flush=True)
        return result
    from .pdf import SharedPdfRenderer
    with SharedPdfRenderer() as renderer:
        return _fetch_selected(cfg, state, date, taxes, renderer, input_source=input_source)

def _fetch_selected(cfg, state, date, taxes, renderer, input_source=None):
    failed = 0
    counts = Counter()
    stopped_reason = None
    processed = 0
    completed_observations = []
    try:
        for index, tax in enumerate(taxes, 1):
            processed = index
            try:
                status, directory = collect_one(state, cfg['output'], date, tax,
                                                renderer=renderer, input_source=input_source)
                counts[status] += 1
                if (directory / 'manifest.json').is_file():
                    completed_observations.append(directory)
                print(f'[{index}/{len(taxes)}] {tax} {status}', flush=True)
            except Exception as exc:
                failed += 1
                category, status_code, retryable = classify_exception(exc)
                counts[category] += 1
                state.failure(tax, type(exc).__name__, category, status_code, retryable)
                suffix = f' category={category}' + (f' http={status_code}' if status_code else '')
                print(f'[{index}/{len(taxes)}] {tax} failed: {type(exc).__name__}{suffix}', flush=True)
                if status_code in (401, 403, 429):
                    stopped_reason = category
                    print(f'Stopped: {category} (HTTP {status_code}).', flush=True)
                    break
            if index < len(taxes): time.sleep(cfg['delay_seconds'])
    finally:
        summary = {'date': date, 'processed': processed, 'total': len(taxes),
                   'failed': failed, 'by_category': dict(counts),
                   'stopped_reason': stopped_reason,
                   'completed': processed == len(taxes) and stopped_reason is None}
        summary_path = Path(cfg['output']) / 'fetch-summary.json'
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
        print('SUMMARY ' + json.dumps(summary, ensure_ascii=False), flush=True)
    cleaned = _clean_completed_observations(cfg, date, completed_observations)
    return 1 if failed or not cleaned else 0


def _clean_completed_observations(cfg, date, directories):
    if not directories:
        return True
    structured_output = Path(cfg.get('structured_output', 'data/structured'))
    try:
        summary = import_observations(
            Path(cfg['output']), structured_output, date, directories
        )
    except Exception as exc:
        print(f'SQLITE_CLEAN_FAILED {type(exc).__name__}: {exc}', flush=True)
        return False
    print('SQLITE_CLEAN ' + json.dumps(summary, ensure_ascii=False), flush=True)
    return True


def _write_checkpoint(path, date, total, selection_hash, processed, completed, counts,
                      stopped_reason=None, no_match_tax_ids=None):
    payload = {'schema_version': 1, 'date': date, 'total': total,
               'selection_hash': selection_hash,
               'processed': processed, 'completed_tax_ids': completed,
               'by_category': dict(counts), 'stopped_reason': stopped_reason,
               'updated_at': now()}
    if no_match_tax_ids is not None:
        payload['no_match_tax_ids'] = list(no_match_tax_ids)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Direct replacement is used for portability on Windows network/sandbox
    # filesystems where os.replace can be denied even within the same folder.
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')


def run_batches(cfg, state, date, taxes, batch_size, checkpoint_path,
                renderer_factory=None, max_retries=0, backoff_base=1.0,
                input_source=None):
    """Run serial batches with durable per-tax checkpointing.

    A processed ID is checkpointed even when it is a deterministic failure, so a
    resume never loops forever over no-match candidates. Retryable failures remain
    visible in State and can be selected by a later run with retry_transport.
    """
    checkpoint_path = Path(checkpoint_path)
    completed, counts = [], Counter()
    completed_observations = []
    upstream_sha = (input_source or {}).get('registry_manifest_sha256') or (input_source or {}).get('egp_manifest_sha256')
    monthly = (input_source or {}).get('source_type') in ('egp_batch_jp_no_csv', 'common_identifier_registry')
    no_matches = [] if monthly else None
    selection = '\n'.join(taxes)
    if upstream_sha:
        selection += '\negp-manifest:' + upstream_sha
    selection_hash = hashlib.sha256(selection.encode('utf-8')).hexdigest()
    if checkpoint_path.is_file():
        saved = json.loads(checkpoint_path.read_text(encoding='utf-8'))
        if (saved.get('date') != date or saved.get('total') != len(taxes) or
                saved.get('selection_hash') != selection_hash):
            raise ValueError('Checkpoint does not match date, total or selected tax IDs')
        selected = set(taxes)
        completed = [tax for tax in saved.get('completed_tax_ids', []) if tax in selected]
        counts.update(saved.get('by_category', {}))
        if monthly:
            previous_misses = saved.get('no_match_tax_ids')
            if previous_misses is None and counts['no_exact_match']:
                if counts['no_exact_match'] != len(completed):
                    raise ValueError('Legacy checkpoint mixes outcomes; use a separate checkpoint')
                previous_misses = completed
            no_matches = list(previous_misses or ())
    done = set(completed)
    remaining = [tax for tax in taxes if tax not in done]
    failed = 0
    stopped_reason = None
    renderer_factory = renderer_factory or _shared_renderer_factory
    for offset in range(0, len(remaining), max(1, batch_size)):
        batch = remaining[offset:offset + max(1, batch_size)]
        with renderer_factory() as renderer:
            for tax in batch:
                attempts = 0
                while True:
                    try:
                        status, directory = collect_one(
                            state, cfg['output'], date, tax, renderer=renderer,
                            input_source=input_source,
                        )
                        counts[status] += 1
                        if (directory / 'manifest.json').is_file():
                            completed_observations.append(directory)
                        print(f'[{len(done)+1}/{len(taxes)}] {tax} {status}', flush=True)
                        break
                    except Exception as exc:
                        category, status_code, retryable = classify_exception(exc)
                        if retryable and category == 'transport_error' and attempts < max_retries:
                            attempts += 1
                            time.sleep(backoff_base * (2 ** (attempts - 1)))
                            continue
                        skipped = monthly and category == 'no_exact_match'
                        if skipped:
                            no_matches.append(tax)
                        else:
                            failed += 1
                        counts[category] += 1
                        state.failure(tax, type(exc).__name__, category, status_code, retryable)
                        outcome = 'skipped' if skipped else 'failed'
                        print(f'[{len(done)+1}/{len(taxes)}] {tax} {outcome}: {type(exc).__name__} '
                              f'category={category}', flush=True)
                        if status_code in (401, 403, 429):
                            stopped_reason = category
                        break
                if not stopped_reason:
                    done.add(tax)
                    completed.append(tax)
                _write_checkpoint(checkpoint_path, date, len(taxes), selection_hash, len(done), completed,
                                  counts, stopped_reason, no_matches)
                if stopped_reason:
                    break
                if len(done) < len(taxes):
                    time.sleep(cfg['delay_seconds'])
        if stopped_reason:
            break
    summary = {'date': date, 'processed': len(done), 'total': len(taxes),
               'failed': failed, 'by_category': dict(counts),
               'stopped_reason': stopped_reason,
               'completed': len(done) == len(taxes) and stopped_reason is None}
    if monthly:
        summary['skipped_no_exact_match'] = len(no_matches)
        if remaining == []:
            _write_checkpoint(checkpoint_path, date, len(taxes), selection_hash, len(done), completed,
                              counts, stopped_reason, no_matches)
    (Path(cfg['output']) / 'fetch-summary.json').write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    print('SUMMARY ' + json.dumps(summary, ensure_ascii=False), flush=True)
    cleaned = _clean_completed_observations(cfg, date, completed_observations)
    return 1 if failed or not cleaned else 0


def _shared_renderer_factory():
    from .pdf import SharedPdfRenderer
    return SharedPdfRenderer()
