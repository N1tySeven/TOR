"""Join DBD misses to verified e-GP Cleaner rows without querying DBD."""
import csv
import hashlib
import json
from pathlib import Path
import re
from tempfile import NamedTemporaryFile


TABLES = (
    ('contracts.csv', 'contractor', 'contractor_tax_id', 'contractor_type', 'contract_control_id'),
    ('bidders.csv', 'bidder', 'bidder_tax_id', 'bidder_type', 'bidder_sequence'),
)
FIELDS = (
    'egp_source_batch', 'batch_month', 'jp_no', 'lookup_status', 'project_id', 'role',
    'source_reference', 'source_file', 'source_row', 'cleaned_file', 'cleaned_row', 'trace_status',
)


def verify_trace_sources(manifest_path, manifest_sha=None):
    manifest_path = Path(manifest_path)
    data = manifest_path.read_bytes()
    if manifest_sha and hashlib.sha256(data).hexdigest() != manifest_sha:
        raise ValueError('Cleaner manifest SHA-256 changed before DBD trace')
    manifest = json.loads(data)
    if manifest.get('schema') != 'egp-batch-clean-v1':
        raise ValueError('Expected e-GP Cleaner manifest for DBD trace')
    batch = manifest['source_batch']
    if not re.fullmatch(r'(?:25|26)[0-9]{2}(?:0[1-9]|1[0-2])', batch):
        raise ValueError('Invalid source batch in DBD trace manifest')
    if manifest['batch_month'] != f'{int(batch[:4])-543:04d}-{batch[4:]}':
        raise ValueError('Inconsistent batch month in DBD trace manifest')
    for name, _, id_field, type_field, reference in TABLES:
        path = manifest_path.parent / name
        with path.open('rb') as stream:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        if digest != manifest['output_files'][name]['sha256']:
            raise ValueError(f'{name} SHA-256 does not match the Cleaner manifest')
        with path.open(encoding='utf-8-sig', newline='') as stream:
            columns = set(csv.DictReader(stream).fieldnames or ())
        if not {id_field, type_field, reference, 'project_id', 'batch_month',
                'source_file', 'source_row'} <= columns:
            raise ValueError(f'Missing trace columns in {name}')
    return manifest


def write_no_match_trace(manifest_path, tax_ids, target, *, manifest_sha=None):
    manifest_path = Path(manifest_path)
    manifest = verify_trace_sources(manifest_path, manifest_sha)
    target = Path(target)
    if target.resolve().parent == manifest_path.resolve().parent:
        if target.name in {'manifest.json', 'jp_no.csv', 'contracts.csv', 'bidders.csv',
                           'projects.csv', 'coordinates.csv', 'completed_contracts.csv',
                           'dept_code.csv', 'quality_issues.csv'}:
            raise ValueError('Report may not overwrite Cleaner output')
    wanted = set(tax_ids)
    if not all(re.fullmatch(r'[0-9]{13}', tax) for tax in wanted):
        raise ValueError('Expected 13-digit DBD lookup IDs')
    month = manifest['batch_month']
    batch = manifest['source_batch']
    found = set()
    projects = set()
    links = 0
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(dir=target.parent, prefix='.no-match-', suffix='.tmp',
                                mode='w', encoding='utf-8-sig', newline='', delete=False) as csv_file:
            temporary = Path(csv_file.name)
            csv_out = csv.writer(csv_file)
            csv_out.writerow(FIELDS)
            if wanted:
                for name, role, id_field, type_field, key in TABLES:
                    with (manifest_path.parent / name).open(encoding='utf-8-sig', newline='') as stream:
                        rows = csv.DictReader(stream)
                        for line, row in enumerate(rows, 2):
                            tax = row[id_field]
                            if tax not in wanted or row[type_field] != 'นิติบุคคล':
                                continue
                            if row['batch_month'] != month:
                                raise ValueError(f'Unexpected source month in {name} record {line}')
                            found.add(tax)
                            projects.add(row['project_id'])
                            links += 1
                            csv_out.writerow((batch, month, tax, 'no_exact_match', row['project_id'],
                                              role, row[key], row['source_file'], row['source_row'],
                                              name, line, 'linked'))
            for tax in sorted(wanted - found):
                csv_out.writerow((batch, month, tax, 'no_exact_match', '', '', '', '', '',
                                  '', '', 'source_row_not_found'))
        temporary.replace(target)
    finally:
        if temporary is not None and temporary.exists():
            temporary.unlink()
    return {'lookup_ids': len(wanted), 'linked_ids': len(found), 'project_links': links,
            'distinct_projects': len(projects), 'ids_without_source': len(wanted - found),
            'report': str(target)}
