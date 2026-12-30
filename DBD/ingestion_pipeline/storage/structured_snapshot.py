"""Immutable derived SQLite publication. Single publishing host; OS-lock serialized."""
import hashlib
import io
import json
import os
import re
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from .minio_storage import MinioStorageError, MinioStorageConflictError


@contextmanager
def publication_lock(identity):
    folder = Path(tempfile.gettempdir()) / 'datapipeline-structured-publish'
    folder.mkdir(exist_ok=True)
    path = folder / (hashlib.sha256(identity.encode()).hexdigest() + '.lock')
    with path.open('a+b') as stream:
        stream.seek(0, 2)
        if stream.tell() == 0:
            stream.write(b'0')
            stream.flush()
        deadline = time.monotonic() + 120
        while True:
            stream.seek(0)
            try:
                if os.name == 'nt':
                    import msvcrt
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError('Structured publication lock timed out')
                time.sleep(.05)
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == 'nt':
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _read(client, bucket, key):
    try:
        client.stat_object(bucket, key)
        response = client.get_object(bucket, key)
    except Exception as exc:
        if getattr(exc, 'status_code', None) == 404 or getattr(exc, 'code', None) in {'NoSuchKey','NoSuchBucket','NotFound'}:
            return None
        raise MinioStorageError('Cannot read derived object: ' + key) from exc
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def _put(client, bucket, key, payload, content_type):
    old = _read(client, bucket, key)
    if old is not None:
        if old != payload:
            raise MinioStorageConflictError('Conflicting derived object: ' + key)
        return 'already_stored'
    try:
        client.put_object(bucket, key, io.BytesIO(payload), length=len(payload),
                          content_type=content_type, metadata={'sha256':hashlib.sha256(payload).hexdigest()})
    except Exception as exc:
        raise MinioStorageError('Derived upload failed: ' + key) from exc
    if _read(client, bucket, key) != payload:
        raise MinioStorageError('Derived upload verification failed: ' + key)
    return 'stored'


def publish_sqlite(data_path, manifest_path, client, bucket, partition, run_id, *, validate_database=None,
                   retry_io=None):
    data_path, manifest_path = Path(data_path), Path(manifest_path)
    data, manifest_bytes = data_path.read_bytes(), manifest_path.read_bytes()
    manifest = json.loads(manifest_bytes.decode('utf-8'))
    meta = manifest.get('sqlite', {})
    source = manifest.get('source_id', 'egp')
    schema = manifest.get('schema_version', '')
    for value in (source, schema, partition, run_id):
        if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9._-]+', value):
            raise ValueError('Unsafe structured object key')
    digest, manifest_hash = hashlib.sha256(data).hexdigest(), hashlib.sha256(manifest_bytes).hexdigest()
    if (meta.get('path') != data_path.name or meta.get('bytes') != len(data) or meta.get('sha256') != digest
            or manifest.get('partition_key') != partition or not data.startswith(b'SQLite format 3\x00')):
        raise ValueError('SQLite snapshot does not match manifest')
    if any(Path(str(data_path) + suffix).exists() for suffix in ('-wal','-shm','-journal')):
        raise ValueError('SQLite delivery must be standalone without sidecars')
    # Validate the exact bytes to be uploaded, not a DB plus adjacent WAL.
    db = sqlite3.connect(':memory:')
    try:
        db.deserialize(data)
        if db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or db.execute('PRAGMA foreign_key_check').fetchone():
            raise ValueError('SQLite snapshot integrity check failed')
        if validate_database is not None:
            # Adapter contract sees exactly the already-hashed bytes we upload,
            # not a separately re-opened path or a manifest-selected schema.
            validate_database(db, manifest)
        if 'table_counts' in manifest:
            counts = manifest['table_counts']
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
            if not isinstance(counts, dict) or set(counts) != tables:
                raise ValueError('SQLite table-count contract mismatch')
            for table, expected in counts.items():
                if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', table) or type(expected) is not int or expected < 0:
                    raise ValueError('Invalid SQLite table count')
                if db.execute('SELECT count(*) FROM "' + table + '"').fetchone()[0] != expected:
                    raise ValueError('SQLite table count mismatch: ' + table)
    finally:
        db.close()
    if data_path.read_bytes() != data:
        raise ValueError('SQLite changed during publication validation')
    prefix = f'derived/structured/{source}/{partition}/{schema}/{run_id}'
    data_key, manifest_key, marker_key = [prefix + '/' + name for name in (data_path.name, 'structured-manifest.json', '_STORED')]
    marker = {'version':2,'source_id':source,'partition_key':partition,'schema_version':schema,'run_id':run_id,
              'sqlite':{'key':data_key,'bytes':len(data),'sha256':digest},
              'manifest':{'key':manifest_key,'bytes':len(manifest_bytes),'sha256':manifest_hash}}
    marker_bytes = (json.dumps(marker, sort_keys=True, indent=2) + '\n').encode()
    # Conservative cross-process identity, independent of client object addresses.
    identity = bucket + '/' + prefix
    def transfer(call, operation, key):
        return retry_io(call, operation=operation, object_key=key) if retry_io else call()
    with publication_lock(identity):
        # A previously committed marker must agree before any writes.
        existing = transfer(lambda: _read(client, bucket, marker_key), 'inspect_marker', marker_key)
        if existing is not None and existing != marker_bytes:
            raise MinioStorageConflictError('Conflicting structured marker')
        # Retry the complete inspect/put/readback operation. A timeout after
        # remote commit will read and reuse identical bytes, never blindly PUT.
        statuses = [transfer(lambda: _put(client,bucket,data_key,data,'application/vnd.sqlite3'),
                             'put_and_verify', data_key),
                    transfer(lambda: _put(client,bucket,manifest_key,manifest_bytes,'application/json'),
                             'put_and_verify', manifest_key)]
        transfer(lambda: _put(client,bucket,marker_key,marker_bytes,'application/json'),
                 'put_and_verify', marker_key)
    return {'status':'stored' if 'stored' in statuses else 'already_stored','prefix':prefix,
            'data_key':data_key,'data_sha256':digest,'manifest_key':manifest_key,
            'manifest_sha256':manifest_hash,'marker_key':marker_key,
            'project_count':manifest.get('row_counts',{}).get('total',0)}

