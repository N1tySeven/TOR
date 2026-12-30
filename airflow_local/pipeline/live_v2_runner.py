"""Fresh upstream collection into a dedicated SILO test stack; never production storage."""
import csv
from datetime import date,timedelta,datetime
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo
from local_v2_runner import (ROOT,stage,read_stage,file_record,registry_rows,digest,
                             publish,validate_target,from_source_record,_atomic_json)

def collection_mode():return 'live'

def freeze_scope(path,value):
    if path.exists():
        if json.loads(path.read_text(encoding='utf-8'))!=value:
            raise ValueError('Live scope changed; refuse checkpoint reuse')
    else:_atomic_json(path,value)

def select_items(selected,found,limit):
    selected=dict(selected);deferred={}
    for rid,item in sorted(found.items()):
        if rid in selected:continue
        if len(selected)<limit:selected[rid]=item
        else:deferred[rid]=item
    return selected,deferred

def rss_live(root,chosen,day,limit=1000,source=None):
    from rss_pipeline.feed import Live,parse
    from rss_pipeline.state import plan_queries
    from rss_pipeline.bundles import fetch_files,stage_bundle
    from connectors.egp_rss.connector import RSSConnector
    from types import SimpleNamespace
    from rss_pipeline.identity import SOURCE,announcement_id
    source=source or Live(wait_on_429=True)
    base=root/'rss';base.mkdir(parents=True,exist_ok=True)
    scope={'day':day,'limit':limit,'departments':chosen['departments'][:100],
           'types':['15','D0'],'lookback_days':30}
    freeze_scope(base/'scope.json',scope)
    statepath=base/'collection-checkpoint.json'
    state=json.loads(statepath.read_text()) if statepath.exists() else {
        'selected':{},'deferred':{},'queries':{},'completed':{},'failures':{}}
    state.setdefault('quarantine',{})
    selected=state['selected']
    feeds=base/'feeds';feeds.mkdir(exist_ok=True)
    for offset in range(scope['lookback_days']):
        if len(selected)>=limit:break
        query_day=(date.fromisoformat(day)-timedelta(days=offset)).isoformat()
        for q in plan_queries(query_day,scope['departments'],scope['types']):
            if len(selected)>=limit:break
            qkey=hashlib.sha256(json.dumps(q,sort_keys=True).encode()).hexdigest()
            cache=feeds/(qkey+'.xml')
            if cache.exists():raw=cache.read_bytes()
            else:
                raw=source.feed(q)
                tmp=cache.with_suffix('.partial');tmp.write_bytes(raw);tmp.replace(cache)
            expected,rows,groups,status=parse(q,raw)
            state['queries'][qkey]={'query':q,'expected':expected,'received':len(rows),
                                     'status':status,'feed_sha256':hashlib.sha256(raw).hexdigest()}
            if status=='failed':
                _atomic_json(statepath,state);raise ValueError('RSS feed parse/identity failure')
            bad=[]
            for index,(item,error) in enumerate(rows):
                if not error:continue
                bad.append({'index':index,'reason':error,'item':item,
                            'query':q,'feed_sha256':hashlib.sha256(raw).hexdigest()})
                try:
                    invalid_id=announcement_id(item)
                except (ValueError,TypeError,OverflowError):
                    invalid_id=None
                if invalid_id:
                    selected.pop(invalid_id,None)
                    state['deferred'].pop(invalid_id,None)
            if bad:
                quarantine=base/'quarantine';quarantine.mkdir(exist_ok=True)
                _atomic_json(quarantine/(qkey+'.json'),bad)
                state['quarantine'][qkey]=bad
                print(json.dumps({'event':'rss_quarantine','query_id':qkey,'count':len(bad)}),flush=True)
            selected,deferred=select_items(selected,groups,limit)
            state['selected']=selected;state['deferred'].update(deferred)
            _atomic_json(statepath,state)
            print(json.dumps({'event':'rss_discovery','selected':len(selected),'target':limit,
                              'queries':len(state['queries']),'coverage':status}),flush=True)
    records=[]
    bundles=base/'bundles'
    for rid,item in sorted(selected.items()):
        try:
            if rid in state['completed']:
                path=base/state['completed'][rid]
            else:
                files=fetch_files(item['links'],base/'cache'/rid,source.get)
                path=stage_bundle(item,files,bundles)
            ctx=SimpleNamespace(source_id=SOURCE,partition_key=item['day'],
                                partition_kind='logical_date',run_id='live-e2e-20261230-rss')
            materialized=RSSConnector(bundles,base/'unused.sqlite3').load(ctx,path)
            records.append(from_source_record(materialized.record,materialized.artifact_paths,
                entity_refs={'project_id':item['project_id'],'dept_code':item['dept_id'],'type':item['type']}))
            state['completed'][rid]=str(path.relative_to(base));state['failures'].pop(rid,None)
            _atomic_json(statepath,state)
            print(json.dumps({'event':'rss_download','completed':len(state['completed']),
                              'selected':len(selected),'record_id':rid}),flush=True)
        except Exception as exc:
            state['failures'][rid]=type(exc).__name__;_atomic_json(statepath,state)
            raise
    stage(root,'rss',records)
    report={'status':'collected' if len(records)==limit else 'shortfall','target':limit,
            'selected':len(selected),'completed':len(records),'deferred':len(state['deferred']),
            'quarantined':sum(len(items) for items in state['quarantine'].values()),
            'coverage_gaps':[v for v in state['queries'].values() if v['status']!='complete']}
    _atomic_json(base/'live-result.json',report)

def main():
    import argparse
    p=argparse.ArgumentParser();p.add_argument('source',choices=['egp','dbd','rss'])
    p.add_argument('step',choices=['collect','clean','prepare','fetch','publish','verify'])
    args=p.parse_args()
    if os.environ.get('LIVE_E2E_ALLOW_UPSTREAM')!='true':raise ValueError('Live upstream disabled')
    root=Path(os.environ['LOCAL_V2_ROOT']).resolve()
    if root!=Path('/home/airflow/live-e2e/20261230'):raise ValueError('Unexpected live-test runtime')
    day=os.environ.get('LIVE_E2E_DAY','2026-12-29')
    freeze_scope(root/'scope.json',{'run':'live-e2e-20261230','day':day,'dbd':1000,'rss':1000,
                                  'storage':'silo:9000','namespace':'local-v2-live-20261230'})
    from local_v2_runner import make_test_client
    client=make_test_client('silo:9000',os.environ['MINIO_ROOT_USER'],os.environ['MINIO_ROOT_PASSWORD'])
    bucket='local-v2-live-20261230-'+args.source;validate_target('silo:9000',bucket)
    if not client.bucket_exists(bucket):client.make_bucket(bucket)
    import split_runner as old
    import identifier_registry as registry
    from pipeline_runner import Batch,resolve_catalog_batch,clean_csv,collect_catalog
    regbucket='local-v2-live-20261230-registry'
    if not client.bucket_exists(regbucket):client.make_bucket(regbucket)
    store=registry.RegistryStore(client,regbucket)
    run='live-e2e-20261230-'+args.source
    batch=lambda:resolve_catalog_batch(Batch(root/'producer','256910',day,1),'live-e2e-20261230-egp')
    if args.step=='collect':
        collect_catalog(Batch(root/'producer','256910',day,1),'live-e2e-20261230-egp')
    elif args.step=='clean':
        b=batch();clean_csv(b,False)
        stage(root,'egp',[file_record('egp-batch',b.month,b.code,
            {p.name:p for p in b.clean.iterdir() if p.is_file()})])
    elif args.step=='prepare':
        if old.pin(root,args.source,run,store) is None:raise ValueError('Empty live test Registry')
    elif args.step=='fetch' and args.source=='dbd':
        from dbd_round import fetch_round
        from dbd_pipeline.storage import materialize
        from dbd_pipeline.sqlite_export import import_observations
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:os.environ['DBD_PDF_BROWSER']=pw.chromium.executable_path
        chosen,_=old.read_pin(root,'dbd',run);sel=chosen['selection']
        b=old.RegistryBatch(root/'dbd',day,1000,sel['selection_id'],Path(sel['directory']))
        fetch_round(b,100,delay=0.5)
        folders=sorted((b.observations/day).glob('*/*/manifest.json'))
        records=[from_source_record(*materialize(path,day),entity_refs={'jp_no':path.parent.parent.name})
                 for path in folders]
        output=root/'dbd'/'structured'
        if not (output/(day+'.sqlite3')).exists():
            import_observations(b.observations,output,day,[p.parent for p in folders])
        records.append(file_record('dbd-structured',day,day,{'structured-data.sqlite3':output/(day+'.sqlite3')}))
        stage(root,'dbd',records)
        summary=json.loads(b.summary.read_text())
        summary.update(target_identifiers=1000,successful_observations=len(folders),
                       identifier_shortfall=max(0,1000-summary['total']))
        _atomic_json(root/'dbd'/'live-result.json',summary)
    elif args.step=='fetch' and args.source=='rss':
        chosen,_=old.read_pin(root,'rss',run);rss_live(root,chosen,day)
    else:
        publish(root,args.source,client,bucket,'silo:9000',args.step=='verify',max_workers=2)
        if args.source=='egp' and args.step=='publish':
            b=batch();store.ensure();manifest=read_stage(root,'egp')[0][0]
            for kind in registry.TYPES:
                registry.publish(store,kind,'egp-batch',b.month,b.revision,
                    registry_rows(registry.egp_observations(b.clean,kind,bucket,'source/'),manifest))

if __name__=='__main__':main()
