"""Independent inventory/checkpoint snapshot for warm E2E comparison."""
import json
import os
from pathlib import Path
import sqlite3
import sys
import csv
import io
import hashlib
from minio import Minio
from artifact_batch_v2 import _atomic_json
from local_v2_runner import digest

root=Path(os.environ['LOCAL_V2_ROOT'])
client=Minio('silo:9000',access_key=os.environ['MINIO_ROOT_USER'],
             secret_key=os.environ['MINIO_ROOT_PASSWORD'],secure=False)
snapshot={}
provenance_rows=0
for obj in client.list_objects('local-v2-current-registry',recursive=True):
    if not obj.object_name.endswith('/identifiers.csv'):continue
    response=client.get_object('local-v2-current-registry',obj.object_name)
    try: rows=list(csv.DictReader(io.StringIO(response.read().decode('utf-8-sig'))))
    finally:response.close();response.release_conn()
    for row in rows:
        assert row['source_bucket']=='local-v2-current-egp'
        key=row['source_artifact_key'];assert key.startswith('blobs/sha256/')
        response=client.get_object(row['source_bucket'],key)
        try: actual=hashlib.sha256(response.read()).hexdigest()
        finally:response.close();response.release_conn()
        assert actual==key.rsplit('/',1)[-1]
        provenance_rows+=1
print('PASS Registry source blob provenance rows='+str(provenance_rows))
for source in ('egp','dbd','rss'):
    bucket='local-v2-current-'+source
    objects={o.object_name:{'size':o.size,'etag':o.etag}
             for o in client.list_objects(bucket,recursive=True)}
    marker=json.loads((root/source/'complete.json').read_text())
    assert marker['receipt_sha256']==digest(root/source/'receipt.json')
    snapshot[source]={'objects':objects,'stage_sha256':digest(root/source/'stage.json')}
with sqlite3.connect(root/'rss'/'collector'/'collector.sqlite3') as db:
    snapshot['rss']['request_attempts']={table:list(db.execute(f'SELECT count(*),sum(tries) FROM {table}').fetchone())
                                         for table in ('queries','downloads')}
snapshot['dbd']['checkpoints']={str(p.relative_to(root)):digest(p)
                              for p in (root/'dbd').rglob('groups/*.json')}
path=root/'warm-baseline.json'
if sys.argv[1]=='before':
    _atomic_json(path,snapshot)
else:
    assert snapshot==json.loads(path.read_text()), 'Inventory or fetch checkpoints changed on warm run'
    print('PASS warm inventory, stage hashes, RSS request attempts and DBD checkpoints unchanged')
print(json.dumps({k:{'objects':len(v['objects']),
                      'manifests':sum(n.startswith('records/') for n in v['objects']),
                      'blobs':sum(n.startswith('blobs/') for n in v['objects'])}
                  for k,v in snapshot.items()},sort_keys=True))
