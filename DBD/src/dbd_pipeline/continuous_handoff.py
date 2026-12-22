"""Watch EGP connector runs and hand newly closed partitions to DBD."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from .egp_handoff import run_handoff_job, validate_structured_input


_BANGKOK_TZ = timezone(timedelta(hours=7), name='Asia/Bangkok')
_STATE_VERSION = 1
_TERMINAL_STATUSES = {'complete', 'skipped_no_valid_ids', 'needs_retry', 'failed'}


def _now_iso() -> str:
    return datetime.now(_BANGKOK_TZ).isoformat()


def _read_object(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f'invalid_json:{path.name}') from exc
    if not isinstance(value, dict):
        raise ValueError(f'not_json_object:{path.name}')
    return value


def _matching_closed_partition(run_root: Path) -> str | None:
    """Return the ISO partition only when both matching success markers exist."""
    result_path = run_root / 'connector-result.json'
    marker_path = run_root / 'partition-complete.json'
    if not result_path.is_file() or not marker_path.is_file():
        return None
    try:
        result = _read_object(result_path)
        marker = _read_object(marker_path)
    except ValueError:
        return None
    partition = result.get('search_date')
    if (result.get('status') != 'completed' or result.get('exit_code') != 0 or
            not isinstance(partition, str) or marker.get('status') != 'complete' or
            marker.get('partition_key') != partition):
        return None
    try:
        if datetime.strptime(partition, '%Y-%m-%d').date().isoformat() != partition:
            return None
    except ValueError:
        return None
    return partition


def _baseline_partitions(connector_runs: Path) -> list[str]:
    if not connector_runs.is_dir():
        return []
    partitions = {
        partition
        for run_root in connector_runs.iterdir()
        if run_root.is_dir()
        for partition in [_matching_closed_partition(run_root)]
        if partition is not None
    }
    return sorted(partitions)


def _marker_issue(run_root: Path) -> tuple[str | None, str]:
    """Return a safe marker issue category and content fingerprint."""
    digest = hashlib.sha256()
    result_path = run_root / 'connector-result.json'
    marker_path = run_root / 'partition-complete.json'
    for name, path in (('connector-result.json', result_path),
                       ('partition-complete.json', marker_path)):
        digest.update(name.encode('utf-8'))
        try:
            digest.update(path.read_bytes())
        except OSError:
            digest.update(b'<missing>')
    if not result_path.is_file() or not marker_path.is_file():
        return 'markers_pending', digest.hexdigest()
    try:
        result = _read_object(result_path)
        marker = _read_object(marker_path)
    except ValueError:
        return 'markers_invalid', digest.hexdigest()
    if result.get('status') != 'completed' or result.get('exit_code') != 0 or marker.get('status') != 'complete':
        return 'connector_not_successful', digest.hexdigest()
    if result.get('search_date') != marker.get('partition_key'):
        return 'partition_mismatch', digest.hexdigest()
    return None, digest.hexdigest()


def _record_marker_issues(connector_runs: Path, state: dict, event_path: Path) -> bool:
    """Log marker transitions once per content change, avoiding poll log spam."""
    stored = state.setdefault('marker_issues', {})
    changed = False
    present = set()
    if connector_runs.is_dir():
        for run_root in connector_runs.iterdir():
            if not run_root.is_dir():
                continue
            key = run_root.name
            present.add(key)
            reason, fingerprint = _marker_issue(run_root)
            previous = stored.get(key)
            if reason is None:
                if previous:
                    stored.pop(key, None)
                    _append_event(event_path, 'partition_markers_ready', partition_folder=key)
                    changed = True
                continue
            if not previous or previous.get('fingerprint') != fingerprint:
                stored[key] = {'reason': reason, 'fingerprint': fingerprint}
                _append_event(
                    event_path,
                    'partition_not_ready',
                    partition_folder=key,
                    reason=reason,
                    marker_fingerprint=fingerprint,
                )
                changed = True
    for key in set(stored) - present:
        stored.pop(key, None)
        changed = True
    return changed


def _atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f'.{path.name}.', suffix='.tmp', dir=path.parent,
    )
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8', newline='\n') as stream:
            json.dump(value, stream, ensure_ascii=False, sort_keys=True, indent=2)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except FileNotFoundError:
            pass
        raise


def _append_event(path: Path, event: str, **fields) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {'timestamp': _now_iso(), 'event': event, **fields}
    with path.open('a', encoding='utf-8', newline='\n') as stream:
        stream.write(json.dumps(payload, ensure_ascii=False, sort_keys=True) + '\n')


def initialize_watcher_state(
    connector_runs: Path,
    state_path: Path,
    *,
    reset_baseline: bool = False,
) -> dict:
    """Load persisted watcher state or create a baseline of already-closed runs."""
    connector_runs = Path(connector_runs)
    state_path = Path(state_path)
    if state_path.is_file() and not reset_baseline:
        state = _read_object(state_path)
        if (state.get('version') != _STATE_VERSION or
                not isinstance(state.get('baseline_partitions'), list) or
                not isinstance(state.get('inputs'), dict)):
            raise ValueError('continuous watcher state has an unsupported or invalid schema')
        return state

    prior_inputs = {}
    if state_path.is_file() and reset_baseline:
        prior = _read_object(state_path)
        if isinstance(prior.get('inputs'), dict):
            prior_inputs = prior['inputs']
    state = {
        'version': _STATE_VERSION,
        'created_at': _now_iso(),
        'baseline_partitions': _baseline_partitions(connector_runs),
        'inputs': prior_inputs,
    }
    _atomic_json(state_path, state)
    return state


def _invalid_input_fingerprint(run_root: Path, partition: str) -> tuple[str, str]:
    """Fingerprint invalid source files so the same bad input is not logged each poll."""
    digest = hashlib.sha256()
    for name in (
        'derived/structured/structured-data.csv',
        'derived/structured/structured-data.sqlite3',
        'derived/structured/structured-manifest.json',
    ):
        path = run_root / name
        digest.update(name.encode('utf-8'))
        try:
            digest.update(path.read_bytes())
        except OSError:
            digest.update(b'<missing>')
    return f'{partition}|invalid|{digest.hexdigest()}', 'input_invalid'


def discover_closed_partitions(connector_runs: Path, state: dict) -> list[dict]:
    """List valid, successfully closed post-baseline inputs in date order."""
    connector_runs = Path(connector_runs)
    if not connector_runs.is_dir():
        return []
    baseline = set(state.get('baseline_partitions', []))
    candidates = []
    for run_root in connector_runs.iterdir():
        if not run_root.is_dir():
            continue
        partition = _matching_closed_partition(run_root)
        if partition is None or partition in baseline:
            continue
        try:
            validation = validate_structured_input(run_root, partition)
            identity = (
                f"{partition}|{validation['csv_sha256']}|"
                f"{validation['registration_ids_sha256']}"
            )
            candidates.append({
                'partition_key': partition,
                'run_root': run_root.resolve(),
                'input_identity': identity,
                'validation': validation,
            })
        except (OSError, ValueError) as exc:
            identity, category = _invalid_input_fingerprint(run_root, partition)
            candidates.append({
                'partition_key': partition,
                'run_root': run_root.resolve(),
                'input_identity': identity,
                'validation_error': category,
                'error_type': type(exc).__name__,
            })
    return sorted(candidates, key=lambda item: (item['partition_key'], item['input_identity']))


def _coordinator_status(dbd_root: Path, partition: str, validation: dict) -> str | None:
    """Read the durable one-shot job status, when it was written."""
    from .egp_handoff import _input_identity, _job_state_path

    identity = _input_identity(validation)
    job_path = _job_state_path(Path(dbd_root) / 'var' / 'egp_handoff', partition, identity)
    try:
        job = _read_object(job_path)
    except ValueError:
        return None
    status = job.get('status')
    return status if status in _TERMINAL_STATUSES else None


def run_continuous_watcher(
    *,
    connector_runs: Path,
    dbd_root: Path,
    state_path: Path,
    poll_seconds: float = 30,
    retry_limit: int = 2,
    reset_baseline: bool = False,
    stop_requested: Callable[[], bool] | None = None,
    runner: Callable[..., int] | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> int:
    """Continuously run one bounded DBD handoff at a time for new closed inputs."""
    if poll_seconds <= 0:
        raise ValueError('poll_seconds must be positive')
    if retry_limit < 0:
        raise ValueError('retry_limit must be non-negative')
    connector_runs = Path(connector_runs).resolve()
    dbd_root = Path(dbd_root).resolve()
    state_path = Path(state_path).resolve()
    event_path = state_path.parent / 'continuous.events.jsonl'
    stop_requested = stop_requested or (lambda: False)
    runner = runner or run_handoff_job

    state = initialize_watcher_state(
        connector_runs, state_path, reset_baseline=reset_baseline,
    )
    _append_event(
        event_path,
        'watcher_started',
        baseline_count=len(state['baseline_partitions']),
        watched_root=str(connector_runs),
        reset_baseline=bool(reset_baseline),
    )

    try:
        while not stop_requested():
            if _record_marker_issues(connector_runs, state, event_path):
                state['updated_at'] = _now_iso()
                _atomic_json(state_path, state)
            candidates = discover_closed_partitions(connector_runs, state)
            for candidate in candidates:
                identity = candidate['input_identity']
                prior = state['inputs'].get(identity, {})
                if prior.get('status') in _TERMINAL_STATUSES:
                    continue

                now = _now_iso()
                entry = {
                    **prior,
                    'partition_key': candidate['partition_key'],
                    'run_root': str(candidate['run_root']),
                    'status': 'processing',
                    'updated_at': now,
                    'attempts': int(prior.get('attempts', 0)) + 1,
                }
                state['inputs'][identity] = entry
                state['updated_at'] = now
                _atomic_json(state_path, state)

                if 'validation_error' in candidate:
                    entry.update({
                        'status': 'failed',
                        'error_category': candidate['validation_error'],
                        'error_type': candidate.get('error_type'),
                        'updated_at': _now_iso(),
                    })
                    _atomic_json(state_path, state)
                    _append_event(
                        event_path,
                        'partition_input_rejected',
                        partition=candidate['partition_key'],
                        input_identity=identity,
                        reason=candidate['validation_error'],
                    )
                    continue

                _append_event(
                    event_path,
                    'partition_handoff_started',
                    partition=candidate['partition_key'],
                    input_identity=identity,
                    attempt=entry['attempts'],
                )
                try:
                    result = int(runner(
                        egp_run_root=candidate['run_root'],
                        expected_partition=candidate['partition_key'],
                        dbd_root=dbd_root,
                        wait_timeout_seconds=0,
                        retry_limit=retry_limit,
                        poll_seconds=poll_seconds,
                    ))
                except KeyboardInterrupt:
                    _append_event(
                        event_path,
                        'partition_handoff_interrupted',
                        partition=candidate['partition_key'],
                        input_identity=identity,
                    )
                    raise
                except Exception as exc:
                    result = 1
                    entry['error_type'] = type(exc).__name__

                coordinator_status = _coordinator_status(
                    dbd_root, candidate['partition_key'], candidate['validation'],
                )
                if result == 0:
                    status = coordinator_status or 'complete'
                else:
                    status = coordinator_status if coordinator_status in ('needs_retry', 'failed') else 'needs_retry'
                entry.update({
                    'status': status,
                    'coordinator_exit_code': result,
                    'updated_at': _now_iso(),
                })
                state['updated_at'] = entry['updated_at']
                _atomic_json(state_path, state)
                _append_event(
                    event_path,
                    'partition_handoff_finished',
                    partition=candidate['partition_key'],
                    input_identity=identity,
                    status=status,
                    exit_code=result,
                )
                if stop_requested():
                    break

            if not stop_requested():
                state['last_scan_at'] = _now_iso()
                _atomic_json(state_path, state)
                sleeper(poll_seconds)
    except KeyboardInterrupt:
        _append_event(event_path, 'watcher_stopped', reason='keyboard_interrupt')
        return 130

    _append_event(event_path, 'watcher_stopped', reason='stop_requested')
    return 0
