"""Fault probes on real staged outputs, confined to this local SILO stack."""
import io
import json
import os
from pathlib import Path
import uuid
from minio import Minio
from local_v2_runner import validate_target, read_stage, digest
from artifact_v2 import record_key
from artifact_batch_v2 import publish_batch_resumable, BatchPublishError
from artifact_publisher_v2 import publish_record
from smoke_artifact_v2_minio import FailManifestOnce

def main():
    endpoint='silo:9000'
    root=Path(os.environ['LOCAL_V2_ROOT'])
    client=Minio(endpoint,access_key=os.environ['MINIO_ROOT_USER'],
                 secret_key=os.environ['MINIO_ROOT_PASSWORD'],secure=False)
    results={}
    for source in ('egp','dbd','rss'):
        records=read_stage(root,source)
        bucket='local-v2-fault-'+source+'-'+uuid.uuid4().hex[:10]
        validate_target(endpoint,bucket);client.make_bucket(bucket)
        key=record_key(records[-1][0].source,records[-1][0].partition,
                       records[-1][0].record_id,records[-1][0].version)
        wrapper=FailManifestOnce(client,key)
        receipt=root/source/(bucket+'.json')
        kwargs=dict(target_id=endpoint+'/'+bucket,input_fingerprint=source+'-fault',max_workers=4)
        try:
            publish_batch_resumable(wrapper,bucket,records,receipt,**kwargs)
        except BatchPublishError as exc:
            assert exc.receipt['status']=='partial'
        else:
            raise AssertionError('Interruption was not injected')
        assert wrapper.failed
        before=sum(k.startswith('blobs/') for k in wrapper.puts)
        resumed=publish_batch_resumable(wrapper,bucket,records,receipt,**kwargs)
        assert resumed['status']=='complete' and resumed['blobs_uploaded']==0
        assert sum(k.startswith('blobs/') for k in wrapper.puts)==before
        warm=publish_batch_resumable(wrapper,bucket,records,receipt,**kwargs)
        assert warm['blobs_uploaded']==0
        # Same claimed hash and same length, but wrong bytes: refuse without overwrite.
        manifest,paths=records[0]
        entry=next(e for e in manifest.artifacts if e.size_bytes)
        collision_bucket=bucket+'-bad'
        client.make_bucket(collision_bucket)
        body=bytearray(paths[entry.occurrence_id].read_bytes());body[0]^=1
        client.put_object(collision_bucket,entry.blob_key,io.BytesIO(body),len(body))
        try:
            publish_record(client,collision_bucket,manifest,paths)
        except ValueError as exc:
            assert 'collision/content mismatch' in str(exc)
        else:
            raise AssertionError('Wrong bytes were accepted')
        assert not list(client.list_objects(collision_bucket,prefix='records/',recursive=True))
        response=client.get_object(collision_bucket,entry.blob_key)
        try: assert response.read()==bytes(body)
        finally:response.close();response.release_conn()
        results[source]={'interrupted_then_resumed':True,'resume_blob_uploads':0,
                         'warm_blob_uploads':warm['blobs_uploaded'],'same_size_wrong_bytes_refused':True,
                         'bucket':bucket,'records':len(records)}
    from artifact_batch_v2 import _atomic_json
    _atomic_json(root/'fault-results.json',results)
    print(json.dumps(results,sort_keys=True),flush=True)

if __name__=='__main__':main()
