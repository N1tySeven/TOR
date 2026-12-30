"""Adapter to the existing ingestion contract; scan bundles every invocation."""
import hashlib
import json
import sys
import uuid
from .config import PROJECT
from .collection import day
from .normalization import fingerprint, profile_hash

# Keep the developer connector SDK intact while sharing its storage contracts.
sys.path.insert(0, str(PROJECT / 'ingestion_pipeline'))
from core.models import RawArtifact, SourceRecord, build_record_version_id, build_artifact_id, build_artifact_storage_key
from storage.local_filesystem import LocalFilesystemSink
from storage.minio_storage import MinioStorageSink

def sink_for(cfg):
    storage = cfg['storage']
    if storage['backend'] == 'local': return LocalFilesystemSink(PROJECT / storage['root'])
    from minio import Minio
    from urllib3 import PoolManager
    from .s3_timing import TimingPool, JsonTimingLog
    import os
    secret = cfg['credentials'].get('MINIO_SECRET_KEY')
    key = storage.get('access_key') or cfg['credentials'].get('MINIO_ACCESS_KEY')
    if not key or not secret: raise ValueError('Missing MinIO credentials')
    http = PoolManager(timeout=10, retries=False)
    timing_path = cfg['state'].parent / 'logs' / f's3-timing-{os.getpid()}.jsonl'
    # Construct the SDK with a real PoolManager, then wrap its HTTP boundary.
    client = Minio(storage['endpoint'], access_key=key, secret_key=secret,
                   secure=storage['secure'], http_client=http)
    client._http = TimingPool(http, JsonTimingLog(timing_path))
    print('DBD_S3_TIMING_LOG ' + str(timing_path), flush=True)
    return MinioStorageSink(client, storage['bucket'])

def materialize(manifest_path, date):
    directory = manifest_path.parent.resolve()
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    tax = manifest['tax_id']
    import re
    if not re.fullmatch(r'[0-9]{13}', tax): raise ValueError('Invalid tax ID')
    if manifest['date'] != date or directory.parent.name != tax:
        raise ValueError('Bundle date/identity mismatch')
    if manifest.get('schema_version') != 'dbd-observation-v1': raise ValueError('Unknown bundle schema')
    if set(manifest['files']) != {'raw.json', 'company.json', 'profile.pdf'}:
        raise ValueError('Incomplete bundle')
    paths = {name: directory / name for name in manifest['files']}
    hashes = {}
    for name, path in paths.items():
        if path.resolve().parent != directory:
            raise ValueError('Artifact integrity mismatch: ' + name)
        with path.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        if digest != manifest['files'][name]:
            raise ValueError('Artifact integrity mismatch: ' + name)
        hashes[name] = digest
    normalized = json.loads(paths['company.json'].read_text(encoding='utf-8'))
    from .normalization import normalize
    raw = json.loads(paths['raw.json'].read_text(encoding='utf-8'))
    if normalize(raw, tax) != normalized or fingerprint(normalized) != manifest['content_hash']:
        raise ValueError('Semantic hash mismatch')
    paths['observation.json'] = manifest_path
    with manifest_path.open('rb') as stream:
        hashes['observation.json'] = hashlib.file_digest(stream, 'sha256').hexdigest()
    source = 'dbd-datawarehouse'
    version = build_record_version_id(source, tax, 'dbd-bundle-v1', hashes.items())
    artifacts = tuple(RawArtifact(
        artifact_id=build_artifact_id(source,tax,version,name,digest), source_id=source,
        source_record_id=tax, record_version_id=version, logical_artifact_key=name,
        declared_media_type='application/pdf' if name.endswith('.pdf') else 'application/json',
        detected_media_type='application/pdf' if name.endswith('.pdf') else 'application/json',
        size_bytes=paths[name].stat().st_size, sha256=digest,
        storage_key=build_artifact_storage_key(source_id=source,partition_key=date,
            source_record_id=tax,record_version_id=version,logical_artifact_key=name),
        retrieved_at=manifest['checked_at'],original_filename=paths[name].name
    ) for name,digest in hashes.items())
    record = SourceRecord(source_id=source, source_record_id=tax, record_type='company_profile',
        record_version_id=version, partition_key=date, partition_kind='logical_date',
        run_id=manifest['observation_id'], retrieved_at=manifest['checked_at'], artifacts=artifacts,
        source_metadata={
            'content_hash': manifest['content_hash'],
            'profile_hash': profile_hash(raw['details']['profile']),
            'schema_version': normalized['schema_version'],
            **({'source_input': manifest['source_input']}
               if manifest.get('source_input') is not None else {}),
        })
    return record, paths

def manifest_date(manifest_path):
    return json.loads(manifest_path.read_text(encoding='utf-8'))['date']

def ingest(cfg, date):
    folder = cfg['output'] / day(date)
    if not folder.is_dir(): raise ValueError('Date folder missing: ' + str(folder))
    manifests = sorted(folder.glob('*/*/manifest.json'))
    if not manifests: raise ValueError('No completed observation bundles in date folder')
    sink = sink_for(cfg)
    failed, raw_references, log_path = publish_raw(cfg, manifests, sink)
    return finish_delivery(cfg, date, sink, failed, raw_references, log_path)


def _safe_exception_chain(error):
    """Record useful structured diagnostics without exception text or credentials."""
    import re
    chain, seen = [], set()
    while error is not None and id(error) not in seen and len(chain) < 8:
        seen.add(id(error))
        item = {'type': type(error).__name__}
        for name in ('errno', 'status', 'status_code'):
            value = getattr(error, name, None)
            if isinstance(value, int) and not isinstance(value, bool):
                item[name] = value
        code = getattr(error, 'code', None)
        if type(error).__name__ == 'S3Error' and isinstance(code, str) and re.fullmatch(r'[A-Za-z0-9_]{1,64}', code):
            item['code'] = code
        chain.append(item)
        error = error.__cause__ or (None if error.__suppress_context__ else error.__context__)
    return chain


def storage_timeout_retry(call, *, operation, record_id, artifact=None, on_retry=None):
    """Retry only nested storage timeouts; retrying put re-inspects the same blob key."""
    import time
    from urllib3.exceptions import TimeoutError as UrllibTimeout
    from requests.exceptions import Timeout as RequestsTimeout
    waits = (5, 15, 30)
    for attempt in range(len(waits) + 1):
        try:
            return call()
        except Exception as exc:
            pending, seen, timeout = [exc], set(), False
            while pending:
                current = pending.pop()
                if id(current) in seen:
                    continue
                seen.add(id(current))
                if isinstance(current, (TimeoutError, UrllibTimeout, RequestsTimeout)):
                    timeout = True
                for nested in (current.__cause__,
                               None if current.__suppress_context__ else current.__context__,
                               getattr(current, 'reason', None), *current.args):
                    if isinstance(nested, BaseException):
                        pending.append(nested)
            if not timeout or attempt == len(waits):
                raise
            event = {'event': 'storage_timeout_retry', 'status': 'retry', 'operation': operation,
                     'source_record_id': record_id, 'artifact': artifact,
                     'retry': attempt + 1, 'max_retries': len(waits),
                     'wait_seconds': waits[attempt], 'exception_chain': _safe_exception_chain(exc)}
            if on_retry:
                on_retry(event)
            print('DBD_STORAGE_TIMEOUT_RETRY ' + json.dumps(event), flush=True)
            time.sleep(waits[attempt])


def publish_raw(cfg, manifests, sink):
    health = sink.health_check()
    if not health.healthy: raise RuntimeError('Storage health check failed')
    failed = 0
    log_dir = cfg['state'].parent / 'logs'
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / ('ingest-' + uuid.uuid4().hex + '.jsonl')
    def log_retry(event):
        with log_path.open('a', encoding='utf-8') as log:
            log.write(json.dumps(event, ensure_ascii=False) + '\n')
    raw_references = {}
    for i, path in enumerate(manifests, 1):
        event = {'manifest': str(path), 'endpoint': cfg['storage'].get('endpoint'),
                 'bucket': cfg['storage'].get('bucket'), 'source_record_id': path.parent.parent.name}
        operation = 'materialize'
        artifact_name = None
        try:
            # A recovery folder can contain observations written before a date
            # rollover; the manifest is the authoritative logical partition.
            logical_date = manifest_date(path)
            record, paths = materialize(path, logical_date)
            operation = 'put_artifact'
            receipts = []
            for artifact in record.artifacts:
                artifact_name = artifact.logical_artifact_key
                receipts.append(storage_timeout_retry(
                    lambda: sink.put_artifact(artifact, paths[artifact_name]),
                    operation=operation, record_id=record.source_record_id,
                    artifact=artifact_name, on_retry=log_retry))
            operation, artifact_name = 'commit_record', None
            storage_timeout_retry(lambda: sink.commit_record(record, receipts),
                                  operation=operation, record_id=record.source_record_id, on_retry=log_retry)
            operation = 'verify_record'
            verified = storage_timeout_retry(lambda: sink.verify_record(record),
                operation=operation, record_id=record.source_record_id, on_retry=log_retry)
            if not verified.valid: raise ValueError('Stored verification failed')
            operation = 'build_receipt'
            bundle = json.loads(path.read_text(encoding='utf-8'))
            raw_references[path.parent.name] = {
                'tax_id':record.source_record_id,'raw_sha256':bundle['files']['raw.json'],
                'raw_manifest_key':record.artifacts[0].storage_key.split('/artifacts/',1)[0]+'/record-manifest.json',
                'raw_bucket':cfg['storage'].get('bucket'),
                'source_input':bundle.get('source_input'),
            }
            event.update(status='stored', record_version_id=record.record_version_id,
                         receipts=[{'key':r.storage_key,'status':r.status.value} for r in receipts])
            print(f'[{i}/{len(manifests)}] {record.source_record_id} stored/verified', flush=True)
        except Exception as exc:
            failed += 1
            event.update(status='failed', error_category=type(exc).__name__, operation=operation,
                         artifact=artifact_name, exception_chain=_safe_exception_chain(exc))
            print(f'[{i}/{len(manifests)}] {event["source_record_id"]} failed: '
                  f'{type(exc).__name__} operation={operation} artifact={artifact_name}', flush=True)
        with log_path.open('a', encoding='utf-8') as log:
            log.write(json.dumps(event, ensure_ascii=False) + '\n')
    print('Ingestion log: ' + str(log_path))
    return failed, raw_references, log_path


def finish_delivery(cfg, date, sink, failed, raw_references, log_path):
    if not failed and cfg['storage']['backend'] == 'minio':
        from .structured_snapshot import publish_daily
        try:
            result = publish_daily(cfg, date, sink, raw_references)
        except Exception as exc:
            with log_path.open('a', encoding='utf-8') as log:
                log.write(json.dumps({'phase':'structured','status':'failed','date':date,'error_category':type(exc).__name__})+'\n')
            print('STRUCTURED_SQLITE_FAILED ' + type(exc).__name__, flush=True)
            return 1
        with log_path.open('a', encoding='utf-8') as log:
            log.write(json.dumps({'phase':'structured','date':date,**result})+'\n')
        print('STRUCTURED_SQLITE ' + json.dumps(result), flush=True)
    return 1 if failed else 0
