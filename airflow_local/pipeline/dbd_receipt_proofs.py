"""Local attestations of completed batches; never a new claim about current remote bytes."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

POLICY = 'dbd-record-manifest-size-sha256-metadata-v1'
SCHEMA = 'dbd-raw-batch-proof-v1'


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=False).encode()).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(value, sort_keys=True, indent=2), encoding='utf-8')
    temporary.replace(path)


def context(batch, size, sink, *, create=True):
    url = getattr(sink.client, '_base_url', None)
    if url is not None:
        endpoint = ('https://' if url.is_https else 'http://') + url.host
    elif getattr(sink, 'backend_name', None) == 'local':
        endpoint = Path(sink.root).resolve().as_uri()
    else:
        raise ValueError('Unknown storage verification context')
    frozen = read(batch.dbd/'round.json')
    expected = dict(schema='dbd-raw-verification-context-v1', endpoint=endpoint,
                    bucket=sink.bucket, date=batch.date, revision=batch.revision,
                    round_sha256=frozen['sha256'], batch_size=size, policy=POLICY)
    path = batch.dbd/'raw-verification-context.json'
    if path.exists():
        if read(path).get('context') != expected:
            raise ValueError('Raw verification context changed')
    elif not create:
        raise ValueError('Missing raw verification context')
    else:
        legacy = any((batch.dbd/'raw-receipts').glob('*.json'))
        if legacy and url is not None:
            # Legacy receipts have no endpoint. Only adopt the old live runner's
            # endpoint-scoped namespace, never copy receipts to a new server.
            token = hashlib.sha256(url.host.encode()).hexdigest()[:16]
            parts = batch.dbd.parts
            if not any(parts[i:i+2] == ('silo', token) for i in range(len(parts)-1)):
                raise ValueError('Legacy receipts require an endpoint-scoped verification context')
        save(path, {'context': expected, 'created_at': datetime.now(timezone.utc).isoformat(),
                    'legacy_receipts': legacy})
    return expected


def attest(batch, number, receipt, refs, scope, *, fresh=False, adopt=True):
    expected = dict(schema=SCHEMA, context=scope, batch=number, records=len(refs),
                    receipt_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest())
    path = batch.dbd/'raw-receipt-proofs'/f'{number:08}.json'
    if path.exists():
        value = read(path)
        if (any(value.get(key) != item for key, item in expected.items())
                or value.get('basis') not in ('batch_verified', 'legacy_receipt')
                or (value['basis'] == 'batch_verified' and not value.get('verified_at'))
                or (value['basis'] == 'legacy_receipt' and
                    (value.get('verified_at') is not None or not value.get('adopted_at')))):
            raise ValueError('Invalid raw receipt proof')
    elif not adopt:
        raise ValueError('Missing raw receipt proof')
    else:
        now = datetime.now(timezone.utc).isoformat()
        save(path, {**expected, 'basis': 'batch_verified' if fresh else 'legacy_receipt',
                    'verified_at': now if fresh else None,
                    'adopted_at': None if fresh else now})


def verified_references(batch, size, sink, validate):
    """Validate local proof/membership only; safe even after partial raw cleanup."""
    scope = context(batch, size, sink, create=False)
    frozen = read(batch.dbd/'round.json')['ids']
    expected = [f'{n:08}.json' for n in range(1, (len(frozen)+size-1)//size+1)]
    receipts = sorted((batch.dbd/'raw-receipts').glob('*.json'))
    if [path.name for path in receipts] != expected:
        raise ValueError('Raw receipt group membership mismatch')
    refs = {}
    for number, receipt in enumerate(receipts, 1):
        group = frozen[(number-1)*size:number*size]
        outcomes = read(batch.dbd/'groups'/f'{(number-1)*size}.json')
        if set(outcomes) != set(group):
            raise ValueError('Raw receipt checkpoint membership mismatch')
        paths = [batch.observations/batch.date/tax/run/'manifest.json'
                 for tax, run in outcomes.items()
                 if run not in ('not_found', 'ambiguous_match', 'profile_not_found')]
        values = read(receipt)
        validate(batch, paths, values, sink.bucket)
        attest(batch, number, receipt, values, scope, adopt=False)
        if set(refs).intersection(values):
            raise ValueError('Duplicate raw receipt membership')
        refs.update(values)
    return scope, refs


def record_sqlite_verification(batch, scope, refs, result):
    if (result.get('status') not in ('stored', 'already_stored')
            or result.get('project_count') != len(refs)):
        raise ValueError('SQLite verified result membership mismatch')
    save(batch.dbd/'sqlite-verification.json',
         dict(schema='dbd-sqlite-verification-v1', context=scope, records=len(refs),
              references_sha256=digest(refs), verified_at=datetime.now(timezone.utc).isoformat(),
              result=result))


def require_sqlite_verification(batch, scope, refs):
    if not refs:
        return
    path = batch.dbd/'sqlite-verification.json'
    if not path.exists():
        raise ValueError('Missing SQLite verification proof; refusing cleanup')
    proof = read(path)
    result = proof.get('result', {})
    if (proof.get('schema') != 'dbd-sqlite-verification-v1' or proof.get('context') != scope
            or proof.get('records') != len(refs) or proof.get('references_sha256') != digest(refs)
            or not proof.get('verified_at') or result.get('project_count') != len(refs)
            or result.get('status') not in ('stored', 'already_stored')):
        raise ValueError('Invalid SQLite verification proof; refusing cleanup')
