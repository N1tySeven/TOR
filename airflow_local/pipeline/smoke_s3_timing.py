"""Local SILO probe only; no source API or production storage."""
import io
import json
import os
from pathlib import Path
from dbd_pipeline.storage import sink_for

cfg={'storage':{'backend':'minio','endpoint':'silo:9000','secure':False,
                'bucket':'local-v2-live-20261230-timing-smoke'},
     'credentials':{'MINIO_ACCESS_KEY':os.environ['MINIO_ROOT_USER'],
                    'MINIO_SECRET_KEY':os.environ['MINIO_ROOT_PASSWORD']},
     'state':Path('/home/airflow/live-e2e/20261230/diagnostics/timing-smoke.sqlite3')}
sink=sink_for(cfg)
assert sink.health_check().healthy
body=b'local-only-timing-probe'
sink.client.put_object(sink.bucket,'probe.bin',io.BytesIO(body),len(body))
assert sink.client.stat_object(sink.bucket,'probe.bin').size==len(body)
response=sink.client.get_object(sink.bucket,'probe.bin')
try:assert b''.join(response.stream(4))==body
finally:response.close();response.release_conn()
path=sink.client._http.emit.path
events=[json.loads(line) for line in path.read_text().splitlines()]
assert {'PUT','STAT','GET'}.issubset({e['operation'] for e in events})
assert any(e['phase']=='body_complete' for e in events)
print(json.dumps({'status':'passed','operations':sorted({e['operation'] for e in events}),
                  'events':len(events),'log':str(path)}))
