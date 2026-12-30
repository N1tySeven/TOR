"""Local SILO integration of the real Cleaner, Registry, DBD fetch and RSS collector.

Fixture sources replace upstream HTTP only; collection/checkpoint code is reused.
No live mode and no production environment-file loader exists in this entrypoint.
"""
import hashlib
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT/'DBD'), str(ROOT/'DBD/src'),
               str(ROOT/'DBD/ingestion_pipeline'), str(ROOT/'rss-source'),
               str(ROOT/'rss-source/connector')]
from artifact_v2 import ArtifactEntry, RecordManifest, blob_key, record_key
from artifact_v2_adapter import from_source_record
from artifact_batch_v2 import publish_batch_resumable, _atomic_json


def make_test_client(endpoint, access_key, secret_key):
    from minio import Minio
    from urllib3 import PoolManager, Timeout
    return Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False,
                 http_client=PoolManager(timeout=Timeout(connect=30, read=120), retries=False))

def validate_target(endpoint, bucket):
    if endpoint not in ('silo:9000', '127.0.0.1:39200'):
        raise ValueError('Only isolated SILO is allowed')
    if not bucket.startswith('local-v2-') or not bucket.replace('-', '').isalnum():
        raise ValueError('Only local-v2 test buckets are allowed')

def digest(path):
    with Path(path).open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()

def registry_rows(rows, manifest):
    keys={e.original_name:e.blob_key for e in manifest.artifacts}
    for row in rows:
        name=row['source_artifact_key'].rsplit('/',1)[-1]
        yield {**row,'source_artifact_key':keys[name]}

def stage(root, source, records):
    values=[]
    for manifest, paths in records:
        mapped={}
        for k,p in paths.items():
            p=Path(p).resolve()
            if not p.is_relative_to(root.resolve()):
                raise ValueError('Stage path escaped local runtime')
            mapped[k]=str(p.relative_to(root.resolve()))
        values.append({'manifest':manifest.to_dict(), 'paths':mapped})
    if not values:
        raise ValueError('Refusing empty source stage')
    _atomic_json(root/source/'stage.json', values)

def read_stage(root, source):
    result=[]
    for item in json.loads((root/source/'stage.json').read_text(encoding='utf-8')):
        raw=item['manifest']
        manifest=RecordManifest(**{**raw,'artifacts':tuple(ArtifactEntry(**a) for a in raw['artifacts'])})
        paths={k:(root/v).resolve() for k,v in item['paths'].items()}
        for p in paths.values():
            if not p.is_relative_to(root.resolve()) or not p.is_file():
                raise ValueError('Unsafe or missing source path')
        result.append((manifest,paths))
    if not result:
        raise ValueError('Empty source stage')
    return result

def file_record(source, partition, identity, paths, metadata=None):
    entries=[]; content={}
    for i,(name,path) in enumerate(sorted(paths.items())):
        sha=digest(path); occurrence=f'file-{i}'
        entries.append(ArtifactEntry(occurrence,'dataset',name,'local-source://'+name,
                     path.stat().st_size,sha,blob_key(sha)))
        content[occurrence]=path
    version='rv-'+hashlib.sha256(''.join(e.sha256 for e in entries).encode()).hexdigest()
    return RecordManifest(source,partition,identity,version,tuple(entries),metadata=metadata or {}),content

def publish(root, source, client, bucket, endpoint, verify_only=False, max_workers=4):
    records=read_stage(root,source)
    fingerprint=hashlib.sha256(json.dumps([m.to_dict() for m,_ in records],sort_keys=True).encode()).hexdigest()
    receipt=root/source/'receipt.json'; marker=root/source/'complete.json'
    marker.unlink(missing_ok=True)
    if verify_only:
        prior=json.loads(receipt.read_text(encoding='utf-8'))
        keys=sorted(record_key(m.source,m.partition,m.record_id,m.version) for m,_ in records)
        if (prior.get('status')!='complete' or prior.get('bucket')!=bucket
                or prior.get('target_id')!=endpoint+'/'+bucket
                or prior.get('input_fingerprint')!=fingerprint
                or prior.get('expected_manifest_keys')!=keys
                or prior.get('record_count')!=len(records)
                or set(prior.get('verified_records',{}))!=set(keys)):
            raise ValueError('Invalid publication receipt')
        from artifact_publisher_v2 import _remote_matches_source, retry_storage_call
        for manifest,paths in records:
            key=record_key(manifest.source,manifest.partition,manifest.record_id,manifest.version)
            expected=hashlib.sha256((json.dumps(manifest.to_dict(),ensure_ascii=False,
                                     sort_keys=True,separators=(',',':'))+'\n').encode()).hexdigest()
            proof=prior['verified_records'][key]
            if proof.get('verified') is not True or proof.get('manifest_sha256')!=expected:
                raise ValueError('Receipt manifest proof differs')
            for e in manifest.artifacts:
                if not retry_storage_call(lambda: _remote_matches_source(client,bucket,e.blob_key,paths[e.occurrence_id],e.size_bytes,e.sha256)):
                    raise ValueError('Remote blob verification failed')
        result={'status':'verified','record_count':len(records),'blobs_uploaded':0}
    else:
        result=publish_batch_resumable(client,bucket,records,receipt,target_id=endpoint+'/'+bucket,
                                      input_fingerprint=fingerprint,max_workers=max_workers,
                                      reuse_receipt_proofs=True)
    # Publisher streams byte-for-byte remote comparisons; an independent JSON check
    # additionally proves source identities and occurrence metadata survived.
    from artifact_publisher_v2 import retry_storage_call
    for manifest,_ in records:
        key=record_key(manifest.source,manifest.partition,manifest.record_id,manifest.version)
        def read_manifest():
            response=client.get_object(bucket,key)
            try:
                return json.loads(response.read())
            finally:
                response.close();response.release_conn()
        if retry_storage_call(read_manifest) != manifest.to_dict():
            raise ValueError('Remote manifest differs')
    if verify_only:
        _atomic_json(marker,{'status':'verified','receipt_sha256':digest(receipt),
                            'input_fingerprint':fingerprint,'target':endpoint+'/'+bucket,**result})
    print(json.dumps({'source':source,**result}),flush=True)

def main():
    import argparse
    p=argparse.ArgumentParser();p.add_argument('source',choices=['egp','dbd','rss'])
    p.add_argument('step',choices=['collect','clean','prepare','fetch','publish','verify'])
    args=p.parse_args()
    root=Path(os.environ['LOCAL_V2_ROOT']).resolve()
    if not root.is_relative_to(Path('/home/airflow/local-v2')):
        raise ValueError('Runtime must be inside dedicated volume')
    endpoint='silo:9000';bucket='local-v2-current-'+args.source
    validate_target(endpoint,bucket)
    from minio import Minio
    client=make_test_client(endpoint,os.environ['MINIO_ROOT_USER'],os.environ['MINIO_ROOT_PASSWORD'])
    if not client.bucket_exists(bucket):client.make_bucket(bucket)
    import split_runner as old
    import identifier_registry as registry
    from pipeline_runner import Batch, resolve_catalog_batch, clean_csv
    from split_handoff import HandoffStore
    day='2026-10-29';run='local-v2-'+args.source
    batch=lambda: resolve_catalog_batch(Batch(root/'producer','256910',day,1), 'local-v2-egp')
    regbucket='local-v2-current-registry'
    if not client.bucket_exists(regbucket):client.make_bucket(regbucket)
    store=registry.RegistryStore(client,regbucket)
    if args.step=='collect':
        old.collect(root,'local-v2-egp',day,'fixture','initial')
    elif args.step=='clean':
        b=batch();clean_csv(b,False)
        paths={p.name:p for p in b.clean.iterdir() if p.is_file()}
        stage(root,'egp',[file_record('egp-batch',b.month,b.code,paths)])
    elif args.step=='prepare':
        if old.pin(root,args.source,run,store) is None:raise ValueError('Empty Registry')
    elif args.step=='fetch' and args.source=='dbd':
        from dbd_round import fetch_round
        from dbd_pipeline.storage import materialize
        from dbd_pipeline.sqlite_export import import_observations
        chosen,_=old.read_pin(root,'dbd',run);selection=chosen['selection']
        b=old.RegistryBatch(root/'dbd',day,3,selection['selection_id'],Path(selection['directory']))
        with old.fixture_dbd_context():fetch_round(b,2,delay=0)
        folders=sorted((b.observations/day).glob('*/*/manifest.json'))
        records=[from_source_record(*materialize(path,day),entity_refs={'jp_no':path.parent.parent.name}) for path in folders]
        # Reuse a pinned snapshot on publish/retry; export only during fetch.
        output=root/'dbd'/'structured'
        if not (output/(day+'.sqlite3')).exists():
            import_observations(b.observations,output,day,[p.parent for p in folders])
        records.append(file_record('dbd-structured',day,day,
                       {'structured-data.sqlite3':output/(day+'.sqlite3')}))
        stage(root,'dbd',records)
    elif args.step=='fetch' and args.source=='rss':
        from rss_pipeline.run import execute, Fixtures
        from rss_pipeline.state import plan_queries
        from storage.local_filesystem import LocalFilesystemSink
        from connectors.egp_rss.connector import RSSConnector
        from types import SimpleNamespace
        chosen,_=old.read_pin(root,'rss',run)
        queries=plan_queries(day,chosen['departments'][:2],['15','D0'])
        report=execute(root/'rss'/'collector',queries,Fixtures(),LocalFilesystemSink(root/'rss'/'local-copy'))
        if not report['collection_complete']:raise ValueError('RSS collection incomplete')
        candidates=list((root/'rss'/'collector'/'bundles').rglob('download-manifest.json'))
        records=[]
        for path in candidates:
            try:
                ctx=SimpleNamespace(source_id='egp-rss',partition_key=day,
                                    partition_kind='logical_date',run_id='local-v2-rss')
                from rss_pipeline.identity import SOURCE
                ctx.source_id=SOURCE
                connector=RSSConnector(path.parents[3],root/'rss'/'collector'/'collector.sqlite3')
                materialized=connector.load(ctx,path.parent)
            except (ValueError,KeyError) as exc:
                raise ValueError('RSS staged bundle cannot be materialized') from exc
            meta=materialized.record.source_metadata
            refs={k:str(meta[k]) for k in ('project_id','dept_id','type') if meta.get(k)}
            records.append(from_source_record(materialized.record,materialized.artifact_paths,entity_refs=refs))
        stage(root,'rss',records)
        _atomic_json(root/'rss'/'collection-report.json',report)
    else:
        publish(root,args.source,client,bucket,endpoint,args.step=='verify')
        if args.source=='egp':
            b=batch();store.ensure()
            for kind in registry.TYPES:
                manifest=read_stage(root,'egp')[0][0]
                registry.publish(store,kind,'egp-batch',b.month,b.revision,
                    registry_rows(registry.egp_observations(b.clean,kind,bucket,'records/egp-batch/'),manifest))

if __name__=='__main__':main()
