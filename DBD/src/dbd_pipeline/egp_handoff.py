"""Validate EGP's closed-day handoff before a DBD fetch can start."""
import csv
import hashlib
import json
import os
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml

from .inputs import read_csv_ids, read_input_ids, inspect_egp_sqlite
from .locking import file_lock, runtime_lock_path
from .state import State


_BANGKOK_TZ = timezone(timedelta(hours=7), name='Asia/Bangkok')


def _bangkok_now():
    return datetime.now(_BANGKOK_TZ)


def _read_json_object(path):
    try:
        payload = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f'Invalid handoff marker: {path.name}') from exc
    if not isinstance(payload, dict):
        raise ValueError(f'Handoff marker must be a JSON object: {path.name}')
    return payload


def wait_for_closed_partition(run_root, partition_key, timeout_seconds, poll_seconds=1.0):
    """Wait for EGP's process result and closed-partition commit marker.

    A CSV appearing on disk is deliberately insufficient: the EGP connector
    writes it before raw/derived MinIO verification finishes.
    """
    run_root = Path(run_root)
    result_path = run_root / 'connector-result.json'
    marker_path = run_root / 'partition-complete.json'
    deadline = time.monotonic() + max(0.0, float(timeout_seconds))
    while True:
        if result_path.is_file():
            result = _read_json_object(result_path)
            if result.get('search_date') != partition_key:
                raise ValueError('Connector result partition does not match requested EGP partition')
            if result.get('status') != 'completed' or result.get('exit_code') != 0:
                raise ValueError('EGP connector did not complete successfully')
            if marker_path.is_file():
                marker = _read_json_object(marker_path)
                if marker.get('status') != 'complete':
                    raise ValueError('EGP partition completion marker is not complete')
                if marker.get('partition_key') != partition_key:
                    raise ValueError('EGP completion marker partition does not match requested partition')
                return {
                    'partition_key': partition_key,
                    'connector_result': result,
                    'completion_marker': marker,
                    'run_root': run_root,
                }
        if time.monotonic() >= deadline:
            raise TimeoutError(f'Timed out waiting for EGP partition {partition_key} to close')
        time.sleep(min(max(float(poll_seconds), 0.01), max(deadline - time.monotonic(), 0.01)))


def validate_structured_input(run_root, expected_partition):
    """Verify EGP structured CSV against its manifest and extract its tax IDs."""
    structured_dir = Path(run_root) / 'derived' / 'structured'
    csv_path = structured_dir / 'structured-data.csv'
    manifest_path = structured_dir / 'structured-manifest.json'
    sqlite_declared = (structured_dir / 'structured-data.sqlite3').exists()
    closure_path = Path(run_root) / 'partition-complete.json'
    if closure_path.is_file():
        receipt = _read_json_object(closure_path).get('structured_upload') or {}
        if not isinstance(receipt, dict):
            raise ValueError('Invalid structured completion receipt')
        sqlite_declared = sqlite_declared or 'data_sha256' in receipt or str(receipt.get('data_key','')).endswith('.sqlite3')
    if manifest_path.is_file():
        manifest = _read_json_object(manifest_path)
        if sqlite_declared or 'sqlite' in manifest or manifest.get('schema_version') in {'egp-structured-sqlite-v1','egp-structured-sqlite-v2'}:
            return _validate_sqlite_input(structured_dir, manifest_path, manifest, expected_partition)
        if manifest.get('schema_version') not in (None, 'egp-structured-v1'):
            raise ValueError('Unsupported structured manifest schema')
    if not csv_path.is_file() or not manifest_path.is_file():
        raise FileNotFoundError('EGP structured CSV and manifest must both exist')
    manifest = _read_json_object(manifest_path)
    csv_meta = manifest.get('csv')
    if not isinstance(csv_meta, dict):
        raise ValueError('EGP structured manifest is missing CSV metadata')
    csv_bytes = csv_path.read_bytes()
    csv_digest = hashlib.sha256(csv_bytes).hexdigest()
    if manifest.get('partition_key') != expected_partition:
        raise ValueError('Structured manifest partition does not match closed EGP partition')
    if csv_meta.get('path') != csv_path.name:
        raise ValueError('Structured manifest names a different CSV file')
    if csv_meta.get('bytes') != len(csv_bytes) or csv_meta.get('sha256') != csv_digest:
        raise ValueError('Structured CSV does not match its manifest size/SHA-256')

    partition_values = set()
    with csv_path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames:
            raise ValueError('EGP structured CSV has no header')
        partition_column = next(
            (name for name in reader.fieldnames if ''.join(
                char.lower() for char in name if char.isascii() and char.isalnum()
            ) == 'partitionkey'), None)
        if partition_column is None:
            raise ValueError('EGP structured CSV is missing partition_key column')
        for row in reader:
            value = (row.get(partition_column) or '').strip()
            if value:
                partition_values.add(value)
    if partition_values != {expected_partition}:
        raise ValueError('EGP structured CSV rows do not match exactly one expected partition')

    ids, report = read_csv_ids(csv_path)
    id_digest = hashlib.sha256('\n'.join(ids).encode('utf-8')).hexdigest()
    return {
        'data_path': csv_path,
        'data_sha256': csv_digest,
        'format': 'csv',
        'csv_path': csv_path,
        'manifest_path': manifest_path,
        'source_partition_key': expected_partition,
        'csv_sha256': csv_digest,
        'registration_id_count': len(ids),
        'registration_ids_sha256': id_digest,
        'ids': ids,
        'input_report': report,
    }


def _validate_sqlite_input(folder, manifest_path, manifest, partition):
    meta = manifest.get('sqlite')
    if not isinstance(meta, dict) or meta.get('path') != 'structured-data.sqlite3':
        raise ValueError('Invalid SQLite manifest filename')
    path = folder / meta['path']
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if meta.get('bytes') != len(data) or meta.get('sha256') != digest:
        raise ValueError('SQLite size/SHA-256 mismatch')
    source_partition, count = inspect_egp_sqlite(path, manifest=manifest)
    if manifest.get('schema_version') not in {'egp-structured-sqlite-v1','egp-structured-sqlite-v2'} or source_partition != partition or manifest.get('partition_key') != partition:
        raise ValueError('SQLite schema/partition mismatch')
    if manifest.get('row_counts', {}).get('total') != count:
        raise ValueError('SQLite row count mismatch')
    ids, report = read_input_ids(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise ValueError('SQLite changed while validating')
    closure_path = folder.parent.parent / 'partition-complete.json'
    if closure_path.is_file():
        receipt = _read_json_object(closure_path).get('structured_upload', {})
        if (receipt.get('status') not in {'stored','already_stored'} or receipt.get('data_sha256') != digest
                or receipt.get('manifest_sha256') != hashlib.sha256(manifest_path.read_bytes()).hexdigest()):
            raise ValueError('SQLite pair does not match its completed MinIO receipt')
    return {'data_path':path,'data_sha256':digest,'format':'sqlite',
            # Legacy aliases keep coordinator/checkpoint identities stable.
            'csv_path':path,'csv_sha256':digest,'manifest_path':manifest_path,
            'source_partition_key':partition,'ids':ids,'input_report':report,
            'registration_id_count':len(ids),
            'registration_ids_sha256':hashlib.sha256('\n'.join(ids).encode()).hexdigest()}


def _dbd_paths(dbd_root):
    dbd_root = Path(dbd_root).resolve()
    config_path = dbd_root / 'config' / 'pipeline.yaml'
    config = yaml.safe_load(config_path.read_text(encoding='utf-8')) or {}
    paths = {}
    for name, default in (('output', 'data/output'), ('state', 'var/state.sqlite3')):
        value = Path(config.get(name, default))
        paths[name] = value if value.is_absolute() else (dbd_root / value).resolve()
    return paths


def _atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + '\n'
    fd, temporary = tempfile.mkstemp(prefix=f'.{path.name}.', suffix='.tmp', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8', newline='\n') as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _append_event(path, event, **fields):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {'timestamp': _bangkok_now().isoformat(),
               'event': event, **fields}
    with path.open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + '\n')


def _observation_ids(output_root, retrieval_date, input_identity):
    found = set()
    date_root = Path(output_root) / retrieval_date
    if not date_root.is_dir():
        return found
    for manifest_path in date_root.glob('*/*/manifest.json'):
        try:
            manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
            source_input = manifest.get('source_input') or {}
            if (source_input.get('source_file_sha256') == input_identity['csv_sha256'] and
                    source_input.get('registration_ids_sha256') == input_identity['registration_ids_sha256']):
                found.add(str(manifest.get('tax_id') or manifest_path.parents[1].name))
        except (OSError, json.JSONDecodeError):
            continue
    return found


def _read_fetch_summary(path, previous_mtime_ns):
    path = Path(path)
    try:
        stat = path.stat()
        if stat.st_mtime_ns <= previous_mtime_ns:
            return {}
        payload = json.loads(path.read_text(encoding='utf-8'))
        return payload if isinstance(payload, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _run_pipeline(dbd_root, command, log_path, command_runner):
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    argv = ['py', '-3.11', str(Path(dbd_root) / 'pipeline.py'), *map(str, command)]
    with log_path.open('a', encoding='utf-8') as output_stream:
        output_stream.write('COMMAND ' + json.dumps(argv, ensure_ascii=False) + '\n')
        output_stream.flush()
        try:
            command_env = os.environ.copy()
            command_env['DBD_HANDOFF_LOCK_HELD'] = '1'
            result = command_runner(
                argv, cwd=str(dbd_root), stdout=output_stream,
                stderr=subprocess.STDOUT, check=False, env=command_env,
            )
        except OSError as exc:
            output_stream.write(f'LAUNCH_FAILED {type(exc).__name__}\n')
            return 127
    return int(getattr(result, 'returncode', 1))


def _input_identity(validation):
    identity = {
        'source_partition_key': validation['source_partition_key'],
        'csv_sha256': validation['csv_sha256'],
        'registration_ids_sha256': validation['registration_ids_sha256'],
        'registration_id_count': validation['registration_id_count'],
        'source_file_name': Path(validation['csv_path']).name,
    }
    if validation.get('format') == 'sqlite':
        identity.update(source_format='sqlite', source_file_sha256=validation['data_sha256'])
    return identity


def _job_state_path(handoff_root, partition_key, identity):
    job_id = (f"{partition_key}-" + identity['csv_sha256'][:16] + '-' +
              identity['registration_ids_sha256'][:16])
    return Path(handoff_root) / 'jobs' / job_id / 'job.json'


def _has_all_observations(output_root, retrieval_date, ids, identity):
    return set(ids).issubset(_observation_ids(output_root, retrieval_date, identity))


def _ingest_completed(output_root, retrieval_date, dbd_root, job_dir, command_runner):
    config = yaml.safe_load((Path(dbd_root)/'config'/'pipeline.yaml').read_text(encoding='utf-8')) or {}
    if config.get('storage', {}).get('backend', 'minio') != 'minio':
        _append_event(Path(job_dir)/'ingest-blocked.events.jsonl', 'handoff_ingest_blocked', reason='handoff_requires_minio')
        return 1
    date_root = Path(output_root) / retrieval_date
    if not date_root.is_dir() or not any(date_root.glob('*/*/manifest.json')):
        return 0
    return _run_pipeline(
        dbd_root, ['ingest', retrieval_date], Path(job_dir) / 'ingest.log', command_runner,
    )


def _pending_retry_ids(state_path, ids):
    if not Path(state_path).is_file():
        return []
    state = State(Path(state_path))
    selected = set(ids)
    return [tax for tax in state.select('retry_transport') if tax in selected]


def _mark_retry_observations_in_refresh_checkpoint(checkpoint_path, ids, output_root,
                                                    retrieval_date, identity):
    """Merge successful transport retries into the refresh resume checkpoint.

    The retry pass uses its own checkpoint. Without this merge, the subsequent
    refresh resume would fetch those recovered IDs a second time.
    """
    checkpoint_path = Path(checkpoint_path)
    if not checkpoint_path.is_file():
        return
    try:
        checkpoint = json.loads(checkpoint_path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return
    selection_hash = hashlib.sha256('\n'.join(ids).encode('utf-8')).hexdigest()
    if (checkpoint.get('date') != retrieval_date or
            checkpoint.get('total') != len(ids) or
            checkpoint.get('selection_hash') != selection_hash):
        return
    observed = _observation_ids(output_root, retrieval_date, identity)
    completed = list(dict.fromkeys(
        [tax for tax in checkpoint.get('completed_tax_ids', []) if tax in set(ids)] +
        [tax for tax in ids if tax in observed]
    ))
    checkpoint['completed_tax_ids'] = completed
    checkpoint['processed'] = len(completed)
    _atomic_json(checkpoint_path, checkpoint)


def run_handoff_job(*, egp_run_root, expected_partition, dbd_root,
                    wait_timeout_seconds=21600, retry_limit=2, poll_seconds=15,
                    command_runner=subprocess.run, today_provider=None,
                    sleeper=time.sleep):
    """Wait for EGP close, then fetch and ingest the partition's DBD IDs.

    `retry_limit` counts retry_transport passes after the first refresh. A later
    invocation resumes the persisted snapshot date and source-specific files.
    """
    dbd_root = Path(dbd_root).resolve()
    handoff_root = dbd_root / 'var' / 'egp_handoff'
    events_path = handoff_root / 'handoff.events.jsonl'
    try:
        closed = wait_for_closed_partition(
            egp_run_root, expected_partition, wait_timeout_seconds, poll_seconds,
        )
        validation = validate_structured_input(closed['run_root'], expected_partition)
    except (TimeoutError, ValueError, FileNotFoundError) as exc:
        _append_event(events_path, 'egp_partition_not_ready', partition=expected_partition,
                      reason=type(exc).__name__)
        return 1

    identity = _input_identity(validation)
    state_path = _job_state_path(handoff_root, expected_partition, identity)
    job_dir = state_path.parent
    job_dir.mkdir(parents=True, exist_ok=True)
    paths = _dbd_paths(dbd_root)
    if not validation['ids']:
        _atomic_json(state_path, {
            **identity, 'status': 'skipped_no_valid_ids', 'retrieval_date': None,
            'valid_ids': 0, 'updated_at': _bangkok_now().isoformat(),
        })
        _append_event(events_path, 'dbd_job_skipped', partition=expected_partition,
                      reason='no_valid_ids', csv_sha256=identity['csv_sha256'])
        return 0

    lock_path = runtime_lock_path(paths['state'])
    with file_lock(lock_path, poll_seconds, sleeper):
        if state_path.is_file():
            try:
                job = json.loads(state_path.read_text(encoding='utf-8'))
            except (OSError, json.JSONDecodeError) as exc:
                _append_event(events_path, 'dbd_job_state_invalid', partition=expected_partition,
                              reason=type(exc).__name__)
                return 1
            if not isinstance(job, dict):
                _append_event(events_path, 'dbd_job_state_invalid', partition=expected_partition,
                              reason='not_json_object')
                return 1
            if (job.get('csv_sha256') not in (None, identity['csv_sha256']) or
                    job.get('registration_ids_sha256') not in
                    (None, identity['registration_ids_sha256'])):
                _append_event(events_path, 'dbd_job_state_invalid', partition=expected_partition,
                              reason='identity_mismatch')
                return 1
        else:
            job = {}
        if job.get('status') in ('complete', 'skipped_no_valid_ids'):
            return 0

        if today_provider is None:
            retrieval_date = _bangkok_now().date().isoformat()
        else:
            retrieval_date = today_provider()
        retrieval_date = job.get('retrieval_date') or retrieval_date
        job.update({
            **identity,
            'status': 'running',
            'worker_pid': os.getpid(),
            'retrieval_date': retrieval_date,
            'valid_ids': len(validation['ids']),
            'attempts': int(job.get('attempts', 0)),
            'retry_attempts': int(job.get('retry_attempts', 0)),
            'updated_at': _bangkok_now().isoformat(),
        })
        _atomic_json(state_path, job)
        _append_event(events_path, 'dbd_job_started', partition=expected_partition,
                      retrieval_date=retrieval_date, csv_sha256=identity['csv_sha256'],
                      registration_id_count=len(validation['ids']))

        fetch_summary_path = paths['output'] / 'fetch-summary.json'
        previous_summary_mtime = (fetch_summary_path.stat().st_mtime_ns
                                  if fetch_summary_path.exists() else -1)
        last_ingest_code = None
        if not job.get('initial_fetch_attempted'):
            job['attempts'] += 1
            job['last_mode'] = 'refresh'
            _atomic_json(state_path, job)
            code = _run_pipeline(dbd_root, [
                'fetch', retrieval_date, '--input', validation['csv_path'],
                '--mode', 'refresh', '--batch-size', '100',
                '--checkpoint', job_dir / 'checkpoints' / 'refresh.json',
            ], job_dir / 'fetch-refresh.log', command_runner)
            summary = _read_fetch_summary(fetch_summary_path, previous_summary_mtime)
            job['last_fetch_summary'] = summary
            job['initial_fetch_attempted'] = bool(summary)
            job['initial_fetch_completed'] = (
                code == 0 and summary.get('completed') is True and
                int(summary.get('failed', 0)) == 0 and
                summary.get('stopped_reason') is None
            )
            _atomic_json(state_path, job)
            last_ingest_code = _ingest_completed(
                paths['output'], retrieval_date, dbd_root, job_dir, command_runner)

        retry_attempt = int(job.get('retry_attempts', 0))
        while not _has_all_observations(
                paths['output'], retrieval_date, validation['ids'], identity):
            pending = _pending_retry_ids(paths['state'], validation['ids'])
            if pending:
                if retry_attempt >= max(0, int(retry_limit)):
                    break
                retry_attempt += 1
                job['retry_attempts'] = retry_attempt
                job['attempts'] += 1
                job['last_mode'] = 'retry_transport'
                _atomic_json(state_path, job)
                previous_summary_mtime = (fetch_summary_path.stat().st_mtime_ns
                                          if fetch_summary_path.exists() else -1)
                code = _run_pipeline(dbd_root, [
                    'fetch', retrieval_date, '--input', validation['csv_path'],
                    '--mode', 'retry_transport', '--batch-size', '100',
                    '--checkpoint', job_dir / 'checkpoints' / f'retry-{retry_attempt:03d}.json',
                ], job_dir / f'fetch-retry-{retry_attempt:03d}.log', command_runner)
                job['last_fetch_summary'] = _read_fetch_summary(fetch_summary_path, previous_summary_mtime)
                job['last_retry_exit_code'] = code
                _atomic_json(state_path, job)
                last_ingest_code = _ingest_completed(
                    paths['output'], retrieval_date, dbd_root, job_dir, command_runner)
                _mark_retry_observations_in_refresh_checkpoint(
                    job_dir / 'checkpoints' / 'refresh.json', validation['ids'],
                    paths['output'], retrieval_date, identity,
                )
                continue

            # A refresh pass can stop at a 429 before reaching later IDs. Once
            # retryable failures are cleared, resume its checkpoint to cover
            # untouched IDs instead of treating them as permanently missing.
            if job.get('last_mode') != 'refresh' or job.get('last_fetch_summary', {}).get('stopped_reason'):
                job['attempts'] += 1
                job['last_mode'] = 'refresh'
                _atomic_json(state_path, job)
                previous_summary_mtime = (fetch_summary_path.stat().st_mtime_ns
                                          if fetch_summary_path.exists() else -1)
                code = _run_pipeline(dbd_root, [
                    'fetch', retrieval_date, '--input', validation['csv_path'],
                    '--mode', 'refresh', '--batch-size', '100',
                    '--checkpoint', job_dir / 'checkpoints' / 'refresh.json',
                ], job_dir / 'fetch-refresh-resume.log', command_runner)
                job['last_fetch_summary'] = _read_fetch_summary(fetch_summary_path, previous_summary_mtime)
                job['last_resume_exit_code'] = code
                job['initial_fetch_completed'] = (
                    code == 0 and job['last_fetch_summary'].get('completed') is True and
                    int(job['last_fetch_summary'].get('failed', 0)) == 0 and
                    job['last_fetch_summary'].get('stopped_reason') is None
                )
                _atomic_json(state_path, job)
                last_ingest_code = _ingest_completed(
                    paths['output'], retrieval_date, dbd_root, job_dir, command_runner)
                continue
            break

        if _has_all_observations(paths['output'], retrieval_date, validation['ids'], identity):
            ingest_code = last_ingest_code
            if ingest_code is None:
                ingest_code = _ingest_completed(
                    paths['output'], retrieval_date, dbd_root, job_dir, command_runner)
            if ingest_code == 0:
                job['status'] = 'complete'
                job['published_ids'] = len(validation['ids'])
                job['unresolved_ids'] = 0
                job['updated_at'] = _bangkok_now().isoformat()
                _atomic_json(state_path, job)
                _append_event(events_path, 'dbd_job_completed', partition=expected_partition,
                              retrieval_date=retrieval_date,
                              registration_id_count=len(validation['ids']))
                return 0
            job['status'] = 'needs_retry'
            job['last_error'] = 'minio_ingest_failed'
        else:
            observed = _observation_ids(paths['output'], retrieval_date, identity)
            pending = _pending_retry_ids(paths['state'], validation['ids'])
            job['status'] = 'needs_retry' if pending else 'failed'
            job['published_ids'] = len(observed)
            job['unresolved_ids'] = len(set(validation['ids']) - observed)
            job['last_error'] = 'transport_retry_limit' if pending else 'unresolved_nonretryable_or_missing'
        job['updated_at'] = _bangkok_now().isoformat()
        _atomic_json(state_path, job)
        _append_event(events_path, 'dbd_job_incomplete', partition=expected_partition,
                      retrieval_date=retrieval_date, status=job['status'],
                      published_ids=job.get('published_ids', 0),
                      unresolved_ids=job.get('unresolved_ids', 0))
        return 1


def main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(description='Wait for a closed EGP partition, then ingest its IDs into DBD/MinIO')
    parser.add_argument('--egp-run-root', type=Path, required=True)
    parser.add_argument('--partition', required=True)
    parser.add_argument('--dbd-root', type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument('--wait-timeout', type=float, default=21600)
    parser.add_argument('--retry-limit', type=int, default=2)
    parser.add_argument('--poll-seconds', type=float, default=15)
    args = parser.parse_args(argv)
    if args.wait_timeout < 0 or args.retry_limit < 0 or args.poll_seconds <= 0:
        parser.error('timeout/retry must be non-negative and poll-seconds must be positive')
    result = run_handoff_job(
        egp_run_root=args.egp_run_root,
        expected_partition=args.partition,
        dbd_root=args.dbd_root,
        wait_timeout_seconds=args.wait_timeout,
        retry_limit=args.retry_limit,
        poll_seconds=args.poll_seconds,
    )
    print(f'DBD handoff finished with exit code {result}', flush=True)
    return result


if __name__ == '__main__':
    raise SystemExit(main())
