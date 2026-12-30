"""Pinned SQLite delivery snapshots, independent of the mutable daily database."""
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import sys
from pathlib import Path
from .config import PROJECT
from .sqlite_export import enrichment_coverage

sys.path.insert(0, str(PROJECT / 'ingestion_pipeline'))


def _atomic_json(path, payload):
    _atomic_bytes(path, (json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode('utf-8'))


def _atomic_bytes(path, payload):
    path = Path(path)
    descriptor, name = tempfile.mkstemp(prefix='.' + path.name, dir=path.parent)
    try:
        with os.fdopen(descriptor, 'wb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def stage_snapshot(database_path, stage_root, partition, raw_references):
    """Backup committed WAL contents and pin exact bytes plus raw provenance."""
    stage_root = Path(stage_root)
    stage_root.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix='.snapshot-', suffix='.sqlite3', dir=stage_root)
    os.close(descriptor)
    temporary = Path(name)
    try:
        source = sqlite3.connect(Path(database_path).resolve().as_uri() + '?mode=ro', uri=True)
        target = sqlite3.connect(temporary)
        try:
            source.backup(target)
            target.execute('PRAGMA journal_mode=DELETE')
            if target.execute('PRAGMA integrity_check').fetchone()[0] != 'ok' or target.execute('PRAGMA foreign_key_check').fetchone():
                raise ValueError('DBD structured snapshot integrity check failed')
            observations = []
            for oid,tax,raw_sha,checked in target.execute('SELECT observation_id,tax_id,raw_sha256,checked_at FROM observations ORDER BY observation_id'):
                ref = raw_references.get(oid)
                if not ref or ref.get('tax_id') != tax or ref.get('raw_sha256') != raw_sha:
                    raise ValueError('Structured observation has no matching verified raw commit: ' + str(oid))
                observations.append({'observation_id':oid,'checked_at':checked,**ref})
            if {item['observation_id'] for item in observations} != set(raw_references):
                raise ValueError('DBD structured/raw observation membership mismatch; clean the date before ingestion')
            tables = [row[0] for row in target.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            if any(not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', table) for table in tables):
                raise ValueError('Unexpected SQLite table name')
            counts = {table:target.execute('SELECT count(*) FROM ' + table).fetchone()[0] for table in tables}
            coverage = enrichment_coverage(target)
        finally:
            target.close()
            source.close()
        data = temporary.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        manifest = {'manifest_version':2,'source_id':'dbd-datawarehouse','partition_key':partition,
                    'schema_version':'dbd-structured-sqlite-v1','membership':'whole_retrieval_date',
                    'sqlite':{'path':'structured-data.sqlite3','bytes':len(data),'sha256':digest},
                    'table_counts':counts,'row_counts':{'total':len(observations)},'observations':observations,
                    'field_coverage':coverage}
        encoded = (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode()
        version = 'rv-' + digest + '-' + hashlib.sha256(encoded).hexdigest()
        directory = stage_root / version
        directory.mkdir(exist_ok=True)
        dbpath, mpath = directory/'structured-data.sqlite3', directory/'structured-manifest.json'
        for path, payload in ((dbpath,data),(mpath,encoded)):
            if path.exists():
                if path.read_bytes() != payload:
                    raise ValueError('Conflicting pinned structured snapshot')
            else:
                _atomic_bytes(path, payload)
        return dbpath, mpath
    finally:
        temporary.unlink(missing_ok=True)


def publish_daily(cfg, date, sink, raw_references):
    from storage.structured_snapshot import publish_sqlite
    from .structured_io import sqlite_client, retry_policy
    database = Path(cfg['structured_output']) / (date + '.sqlite3')
    stage = Path(cfg['state']).parent / 'structured_delivery' / date
    stage.mkdir(parents=True, exist_ok=True)
    pending_path = stage / 'pending.json'
    client = sqlite_client(sink.client)
    retry = retry_policy(Path(cfg['state']).parent/'logs'/'structured-io.events.jsonl', date)
    print('DBD_SQLITE_IO_CONFIG connect_timeout_seconds=30 read_timeout_seconds=120 max_retries=3', flush=True)

    def publish(path, manifest):
        version = path.parent.name
        match = re.fullmatch(r'rv-([0-9a-f]{64})-([0-9a-f]{64})', version)
        if (not match or hashlib.sha256(path.read_bytes()).hexdigest() != match[1]
                or hashlib.sha256(manifest.read_bytes()).hexdigest() != match[2]):
            raise ValueError('Structured pinned snapshot/manifest hash mismatch')
        return publish_sqlite(path, manifest, client, sink.bucket, date, path.parent.name, retry_io=retry)

    # Always finish the pinned previous delivery before staging newer same-day data.
    if pending_path.exists():
        pending = json.loads(pending_path.read_text(encoding='utf-8'))
        version = pending.get('version', '')
        if not re.fullmatch(r'rv-[0-9a-f]{64}-[0-9a-f]{64}', version):
            raise ValueError('Invalid pending snapshot identity')
        result = publish(stage/version/'structured-data.sqlite3', stage/version/'structured-manifest.json')
        _atomic_json(stage/'latest-result.json', result)
        completed_manifest = json.loads((stage/version/'structured-manifest.json').read_text(encoding='utf-8'))
        observations = completed_manifest.get('observations', [])
        same_membership = (len(observations) == len(raw_references)
            and {row.get('observation_id') for row in observations} == set(raw_references)
            and all(all(row.get(key) == value for key,value in raw_references[row['observation_id']].items())
                    for row in observations))
        pending_path.unlink()
        if same_membership:
            print('DBD_SQLITE_PINNED_RESUMED version=' + version + ' restaged=false', flush=True)
            return result
    path, manifest = stage_snapshot(database, stage, date, raw_references)
    _atomic_json(pending_path, {'version':path.parent.name})
    result = publish(path, manifest)
    _atomic_json(stage/'latest-result.json', result)
    pending_path.unlink()
    return result
