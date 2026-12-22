"""Read registration IDs from common source CSV headers, preserving text IDs."""
import csv
import hashlib
import json
import re
import sqlite3
from pathlib import Path


_ID_HEADERS = {
    'taxid': 0,
    'registrationid': 1,
    'jpno': 2,
}


def _header_key(value):
    return re.sub(r'[^a-z0-9]', '', value.casefold())


def read_csv_ids(path, limit=0):
    values = set()
    rejected = duplicates = 0
    with path.open(encoding='utf-8-sig', newline='') as stream:
        rows = csv.reader(stream)
        header = next(rows, None)
        if not header:
            return [], {'valid': 0, 'rejected': 0, 'duplicates': 0}
        candidates = [
            (priority, index)
            for index, name in enumerate(header)
            if (priority := _ID_HEADERS.get(_header_key(name))) is not None
        ]
        if len(candidates) > 1:
            raise ValueError('CSV must contain only one recognized registration ID column')
        id_column = candidates[0][1] if candidates else 0
        for row_number, row in enumerate(rows, start=1):
            if limit and row_number > limit:
                break
            value = row[id_column].strip() if len(row) > id_column else ''
            # This export loses one leading zero and appends .00. Never use float.
            match = re.fullmatch(r'([0-9]{12,13})(?:\.0+)?', value)
            if not match:
                rejected += 1
                continue
            tax = match[1].zfill(13)
            if tax in values: duplicates += 1
            values.add(tax)
    return sorted(values), {'valid':len(values), 'rejected':rejected, 'duplicates':duplicates}


def inspect_egp_sqlite(path, manifest=None):
    """Verify the versioned SQLite handoff contract without modifying the DB."""
    path = Path(path).resolve()
    if any(Path(str(path) + suffix).exists() for suffix in ('-wal','-shm','-journal')):
        raise ValueError('EGP SQLite delivery must be standalone without sidecars')
    db = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        if db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise ValueError('SQLite integrity check failed')
        meta = db.execute('SELECT source_id,partition_key,schema_version FROM dataset_metadata').fetchall()
        if len(meta) != 1 or meta[0][0] != 'egp' or meta[0][2] not in {'egp-structured-sqlite-v1','egp-structured-sqlite-v2'}:
            raise ValueError('Unknown EGP SQLite source/schema')
        if manifest is not None and manifest.get('schema_version') != meta[0][2]:
            raise ValueError('SQLite schema does not match manifest')
        if meta[0][2] == 'egp-structured-sqlite-v2':
            from .egp_sqlite_contract import validate_v2
            validate_v2(db, manifest)
        partition = meta[0][1]
        bad = db.execute('SELECT count(*) FROM projects WHERE partition_key IS NULL OR partition_key != ?', (partition,)).fetchone()[0]
        if bad:
            raise ValueError('SQLite rows do not match dataset partition')
        # Require the identity columns even for an empty table.
        db.execute('SELECT project_id,tax_id FROM projects LIMIT 0')
        return partition, db.execute('SELECT count(*) FROM projects').fetchone()[0]
    except sqlite3.Error as exc:
        raise ValueError('Invalid EGP SQLite schema') from exc
    finally:
        db.close()


def read_input_ids(path, limit=0):
    path = Path(path)
    if path.suffix.lower() == '.csv':
        return read_csv_ids(path, limit)
    if path.suffix.lower() not in {'.sqlite', '.sqlite3', '.db'}:
        raise ValueError('Unsupported registration input format')
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'projects' not in tables:
            # Registries remain live DBs: their committed WAL is authoritative.
            db.close()
            db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        table = next((name for name in ('projects','successful_tax_ids','bidders') if name in tables), None)
        if table is None:
            raise ValueError('SQLite input has no supported registration table')
        if table == 'projects':
            inspect_egp_sqlite(path)
        rows = db.execute('SELECT tax_id FROM ' + table + ' ORDER BY tax_id').fetchall()
    except sqlite3.Error as exc:
        raise ValueError('Invalid registration SQLite input') from exc
    finally:
        db.close()
    values = set()
    rejected = duplicates = 0
    for row in rows[:limit] if limit else rows:
        value = str(row[0] or '').strip()
        if table != 'projects':
            value = re.sub(r'[\s-]', '', value)
        match = re.fullmatch(r'([0-9]{12,13})(?:\.0+)?' if table == 'projects' else r'([0-9]{13})', value)
        if not match:
            rejected += 1
            continue
        tax = match[1].zfill(13)
        duplicates += tax in values
        values.add(tax)
    return sorted(values), {'valid':len(values),'rejected':rejected,'duplicates':duplicates}


def build_input_provenance(path, retrieval_date, ids, report, input_manifest=None):
    path = Path(path)
    if input_manifest is not None:
        if path.name != 'jp_no.csv':
            raise ValueError('e-GP monthly manifest requires jp_no.csv')
        raw_manifest = Path(input_manifest).read_bytes()
        manifest = json.loads(raw_manifest)
        if isinstance(manifest, dict) and manifest.get('schema') == 'common-identifier-selection-v1':
            from .registry_input import verify_registry_input
            selected = verify_registry_input(input_manifest)
            provenance = build_csv_provenance(path, retrieval_date, ids, report)
            if (provenance['source_file_sha256'] != selected['files']['jp_no.csv']['sha256']
                    or len(ids) != selected['unique_count'] or report.get('rejected') or report.get('duplicates')):
                raise ValueError('Registry JP input does not match selection')
            return {**provenance, 'source_type': 'common_identifier_registry',
                    'source_partition_key': selected['selection_id'],
                    'registry_selection_id': selected['selection_id'],
                    'registry_manifest_sha256': hashlib.sha256(raw_manifest).hexdigest(),
                    'registry_contributions': selected['contributions']}
        if not isinstance(manifest, dict) or manifest.get('schema') != 'egp-batch-clean-v1':
            raise ValueError('Expected an e-GP Cleaner manifest (egp-batch-clean-v1)')
        source_batch = manifest.get('source_batch')
        if not isinstance(source_batch, str) or not re.fullmatch(
                r'(?:25|26)[0-9]{2}(?:0[1-9]|1[0-2])', source_batch):
            raise ValueError('Invalid e-GP source_batch in Cleaner manifest')
        month = f'{int(source_batch[:4])-543:04d}-{source_batch[4:]}'
        if manifest.get('batch_month') != month:
            raise ValueError('Cleaner batch_month does not match source_batch')
        row = (manifest.get('output_files') or {}).get('jp_no.csv') or {}
        provenance = build_csv_provenance(path, retrieval_date, ids, report)
        if row.get('sha256') != provenance['source_file_sha256']:
            raise ValueError('jp_no.csv SHA-256 does not match the Cleaner manifest')
        if row.get('rows') != len(ids) or report.get('rejected') or report.get('duplicates'):
            raise ValueError('jp_no.csv does not match the Cleaner manifest row count')
        return {**provenance, 'source_type': 'egp_batch_jp_no_csv',
                'source_partition_key': month, 'egp_source_batch': source_batch,
                'egp_manifest_file_name': Path(input_manifest).name,
                'egp_manifest_sha256': hashlib.sha256(raw_manifest).hexdigest()}
    if path.suffix.lower() == '.csv':
        return build_csv_provenance(path, retrieval_date, ids, report)
    partition = None
    db = sqlite3.connect(path.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)
    try:
        is_egp = bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='projects'").fetchone())
    finally:
        db.close()
    if is_egp:
        partition, _ = inspect_egp_sqlite(path)
    unique = sorted(set(ids))
    return {'schema_version':'dbd-input-v1','source_type':'egp_structured_sqlite' if is_egp else 'registration_id_sqlite',
            'source_file_name':path.name,'source_file_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),
            'source_partition_key':partition,'retrieval_date':retrieval_date,'registration_id_count':len(unique),
            'registration_ids_sha256':hashlib.sha256('\n'.join(unique).encode()).hexdigest(),
            'valid_rows':int(report.get('valid',0)),'rejected_rows':int(report.get('rejected',0)),
            'duplicate_rows':int(report.get('duplicates',0))}


def build_csv_provenance(path, retrieval_date, ids, report):
    """Describe the exact input file and selected ID set without storing its path."""
    path = Path(path)
    raw_bytes = path.read_bytes()
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        headers = {_header_key(name or '') for name in (reader.fieldnames or [])}
        is_egp = {'partitionkey', 'projectid', 'taxid'}.issubset(headers)
        partition_values = set()
        if is_egp:
            partition_column = next(
                name for name in reader.fieldnames if _header_key(name) == 'partitionkey'
            )
            for row in reader:
                value = (row.get(partition_column) or '').strip()
                if value:
                    partition_values.add(value)
    if is_egp and len(partition_values) > 1:
        raise ValueError('EGP CSV must contain one source partition')
    unique_ids = sorted(set(ids))
    return {
        'schema_version': 'dbd-input-v1',
        'source_type': 'egp_structured_csv' if is_egp else 'registration_id_csv',
        'source_file_name': path.name,
        'source_file_sha256': hashlib.sha256(raw_bytes).hexdigest(),
        'source_partition_key': next(iter(partition_values), None),
        'retrieval_date': retrieval_date,
        'registration_id_count': len(unique_ids),
        'registration_ids_sha256': hashlib.sha256(
            '\n'.join(unique_ids).encode('utf-8')
        ).hexdigest(),
        'valid_rows': int(report.get('valid', 0)),
        'rejected_rows': int(report.get('rejected', 0)),
        'duplicate_rows': int(report.get('duplicates', 0)),
    }


def write_input_manifest(output_root, provenance):
    """Write an immutable, content-addressed sidecar for this retrieval input."""
    date_dir = Path(output_root) / provenance['retrieval_date']
    date_dir.mkdir(parents=True, exist_ok=True)
    upstream_sha = provenance.get('registry_manifest_sha256') or provenance.get('egp_manifest_sha256')
    upstream_suffix = f'-{upstream_sha[:12]}' if upstream_sha else ''
    name = (f"input-manifest-{provenance['source_file_sha256'][:12]}-"
            f"{provenance['registration_ids_sha256'][:12]}{upstream_suffix}.json")
    path = date_dir / name
    encoded = (json.dumps(provenance, ensure_ascii=False, sort_keys=True, indent=2) + '\n').encode('utf-8')
    digest = hashlib.sha256(encoded).hexdigest()
    try:
        with path.open('xb') as stream:
            stream.write(encoded)
    except FileExistsError:
        if path.read_bytes() != encoded:
            raise ValueError('Input manifest path already exists with different content')
    relative_name = f"{provenance['retrieval_date']}/{name}"
    return {**provenance, 'manifest_file': relative_name, 'manifest_sha256': digest}
