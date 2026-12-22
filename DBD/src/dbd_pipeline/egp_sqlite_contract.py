"""Read-only EGP SQLite v2 handoff contract. Mirrored in standalone DBD."""
import re
import json
import sqlite3
from datetime import datetime

V2 = 'egp-structured-sqlite-v2'
REQUIRED_COLUMNS = {
    'dataset_metadata': 'source_id partition_key schema_version parser_version',
    'skipped_projects': 'project_id reason',
    'projects': 'partition_key project_id tax_id winner_name agency_name sub_agency_name item_no project_title contract_amount_baht budget_amount_baht procurement_method province contract_no signed_date contract_status extraction_status missing_fields field_status_json input_manifest_sha256 schema_version parser_version field_provenance_json',
    'procurement_results': 'project_id fetch_status source_path source_sha256 source_size endpoint fetched_at result_metadata_json',
    'bid_result_groups': 'project_id group_index item_description source_json_pointer source_fields_json',
    'bidders': 'project_id group_index bidder_sequence bidder_name bidder_identifier registration_id identifier_kind submitted_price_baht agreed_price_baht evaluation_flag evaluation_status winner_marked_by_source proposal_price_displayed score_type_id source_json_pointer source_fields_json',
    'bidder_members': 'project_id group_index bidder_sequence member_index identifier registration_id name source_json_pointer source_fields_json',
    'bidder_quality_issues': 'project_id issue_index code source_json_pointer details_json',
}
PRIMARY_KEYS = {
    'dataset_metadata': (), 'skipped_projects': ('project_id',),
    'projects': ('project_id',), 'procurement_results': ('project_id',),
    'bid_result_groups': ('project_id','group_index'), 'bidders': ('project_id','group_index','bidder_sequence'),
    'bidder_members': ('project_id','group_index','bidder_sequence','member_index'),
    'bidder_quality_issues': ('project_id','issue_index'),
}
PARENTS = {
    'procurement_results': ('projects', ('project_id',)),
    'bid_result_groups': ('procurement_results', ('project_id',)),
    'bidders': ('bid_result_groups', ('project_id','group_index')),
    'bidder_members': ('bidders', ('project_id','group_index','bidder_sequence')),
    'bidder_quality_issues': ('procurement_results', ('project_id',)),
}


def validate_v2(db, manifest=None):
    """Require usable relations before publication/selection, even on empty DBs."""
    for table, required in REQUIRED_COLUMNS.items():
        columns = db.execute('PRAGMA table_info("' + table + '")').fetchall()
        if not set(required.split()).issubset({c[1] for c in columns}):
            raise ValueError('EGP v2 missing columns/table: ' + table)
        keys = tuple(c[1] for c in sorted(columns, key=lambda c: c[5]) if c[5])
        if keys != PRIMARY_KEYS[table]:
            raise ValueError('EGP v2 invalid primary key: ' + table)
        if table in PARENTS:
            target, names = PARENTS[table]
            foreign = {}
            for row in db.execute('PRAGMA foreign_key_list("' + table + '")'):
                foreign.setdefault(row[0], []).append(row)
            signatures = [(rows[0][2], tuple((r[3],r[4]) for r in sorted(rows,key=lambda r:r[1]))) for rows in foreign.values()]
            if (target, tuple((name,name) for name in names)) not in signatures:
                raise ValueError('EGP v2 invalid foreign key: ' + table)
        nulls = ' OR '.join('"' + name + '" IS NULL' for name in PRIMARY_KEYS[table])
        if nulls and db.execute('SELECT 1 FROM "' + table + '" WHERE ' + nulls + ' LIMIT 1').fetchone():
            raise ValueError('EGP v2 null identity key: ' + table)
    if db.execute('PRAGMA foreign_key_check').fetchone():
        raise ValueError('EGP v2 orphan row')
    if db.execute('SELECT 1 FROM projects p LEFT JOIN procurement_results r ON r.project_id=p.project_id WHERE r.project_id IS NULL LIMIT 1').fetchone():
        raise ValueError('EGP v2 missing project result state')
    meta = db.execute('SELECT source_id,partition_key,schema_version FROM dataset_metadata').fetchall()
    if len(meta) != 1 or meta[0][0] != 'egp' or meta[0][2] != V2:
        raise ValueError('EGP v2 invalid dataset metadata')
    if db.execute('SELECT 1 FROM projects WHERE partition_key IS NULL OR partition_key!=? OR schema_version IS NULL OR schema_version!=? LIMIT 1', (meta[0][1], V2)).fetchone():
        raise ValueError('EGP v2 project partition/schema mismatch')
    if db.execute('SELECT 1 FROM skipped_projects s JOIN projects p ON s.project_id=p.project_id LIMIT 1').fetchone():
        raise ValueError('EGP v2 skipped project is also a business row')
    for pid, status, path, digest, size, endpoint, stamp, metadata_json in db.execute('SELECT project_id,fetch_status,source_path,source_sha256,source_size,endpoint,fetched_at,result_metadata_json FROM procurement_results'):
        if status not in ('available','no_result_rows','source_not_returned','legacy_unavailable'):
            raise ValueError('EGP v2 unknown result fetch state')
        if status == 'legacy_unavailable':
            if any(value is not None for value in (path,digest,size,endpoint,stamp)):
                raise ValueError('EGP v2 legacy state claims source evidence')
        else:
            if (path != 'procure_result.response.json' or not isinstance(digest,str) or not re.fullmatch(r'[0-9a-f]{64}',digest)
                    or type(size) is not int or size <= 0 or endpoint != 'https://process5.gprocurement.go.th/egp-oann10-service/pb/a-egp-allt-project/announcement/getProcureResult'):
                raise ValueError('EGP v2 missing/invalid source provenance')
            try:
                if datetime.fromisoformat(stamp.replace('Z','+00:00')).tzinfo is None:
                    raise ValueError('missing timezone')
            except (TypeError,AttributeError,ValueError) as exc:
                raise ValueError('EGP v2 invalid source observation time') from exc
        try:
            if not isinstance(json.loads(metadata_json),dict): raise ValueError('not object')
        except (TypeError,ValueError) as exc:
            raise ValueError('EGP v2 invalid result metadata') from exc
        count = db.execute('SELECT count(*) FROM bidders WHERE project_id=?', (pid,)).fetchone()[0]
        group_count = db.execute('SELECT count(*) FROM bid_result_groups WHERE project_id=?', (pid,)).fetchone()[0]
        if (status == 'available' and count == 0) or (status != 'available' and count != 0) or (status in ('source_not_returned','legacy_unavailable') and group_count != 0):
            raise ValueError('EGP v2 result state contradicts its child rows')
    if manifest is None:
        return
    if len(meta) != 1 or meta[0][0] != 'egp' or meta[0][1] != manifest.get('partition_key') or meta[0][2] != manifest.get('schema_version') or meta[0][2] != V2:
        raise ValueError('EGP v2 manifest does not match database metadata')
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
    counts = manifest.get('table_counts')
    if not isinstance(counts, dict) or set(counts) != tables:
        raise ValueError('EGP v2 missing table count contract')
    for table, expected in counts.items():
        if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', table) or type(expected) is not int or expected < 0:
            raise ValueError('Invalid EGP v2 table count')
        if db.execute('SELECT count(*) FROM "' + table + '"').fetchone()[0] != expected:
            raise ValueError('EGP v2 table count mismatch: ' + table)
    ids = [row[0] for row in db.execute('SELECT project_id FROM projects ORDER BY project_id')]
    if sorted(manifest.get('project_ids', [])) != ids or manifest.get('row_counts', {}).get('total') != len(ids):
        raise ValueError('EGP v2 project membership/count mismatch')
    statuses = dict(db.execute('SELECT fetch_status,count(*) FROM procurement_results GROUP BY fetch_status'))
    if manifest.get('bidder_status_counts') != statuses:
        raise ValueError('EGP v2 result-state counts mismatch')
    summaries = []
    for pid, status, digest, path in db.execute('SELECT project_id,fetch_status,source_sha256,source_path FROM procurement_results ORDER BY project_id'):
        summaries.append({'project_id': pid, 'fetch_status': status, 'source_sha256': digest, 'source_path': path,
                          'bidder_count': db.execute('SELECT count(*) FROM bidders WHERE project_id=?', (pid,)).fetchone()[0],
                          'member_count': db.execute('SELECT count(*) FROM bidder_members WHERE project_id=?', (pid,)).fetchone()[0]})
    if manifest.get('bidder_results') != summaries:
        raise ValueError('EGP v2 bidder evidence/count mismatch')


def validate_delivery(db, manifest):
    """Source adapter gate on exact publisher bytes, not just a manifest label."""
    try:
        meta = db.execute('SELECT source_id,partition_key,schema_version FROM dataset_metadata').fetchall()
        if (len(meta) != 1 or meta[0][0] != 'egp' or manifest.get('source_id','egp') != 'egp'
                or meta[0][2] not in ('egp-structured-sqlite-v1', V2)
                or meta[0][2] != manifest.get('schema_version') or meta[0][1] != manifest.get('partition_key')):
            raise ValueError('EGP SQLite source/schema/partition does not match manifest')
        if db.execute('SELECT 1 FROM projects WHERE partition_key IS NULL OR partition_key!=? LIMIT 1', (meta[0][1],)).fetchone():
            raise ValueError('EGP SQLite project partition mismatch')
        if db.execute('SELECT count(*) FROM projects').fetchone()[0] != manifest.get('row_counts',{}).get('total'):
            raise ValueError('EGP SQLite project count mismatch')
        if meta[0][2] == V2:
            validate_v2(db, manifest)
    except sqlite3.Error as exc:
        raise ValueError('Invalid EGP SQLite delivery schema') from exc
