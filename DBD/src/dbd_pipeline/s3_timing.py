"""HTTP timing only: no bodies, headers, query values, credentials or retry changes."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import threading
import time
from urllib.parse import urlsplit
import uuid

class JsonTimingLog:
    def __init__(self,path):
        self.path=Path(path);self.lock=threading.Lock();self.warned=False
    def __call__(self,event):
        try:
            with self.lock:
                self.path.parent.mkdir(parents=True,exist_ok=True)
                with self.path.open('a',encoding='utf-8') as stream:
                    stream.write(json.dumps({'at':datetime.now(timezone.utc).isoformat(),
                                             'pid':os.getpid(),**event},ensure_ascii=False)+'\n')
        except OSError:
            # Observability must not change publication/checkpoint success semantics.
            if not self.warned:
                self.warned=True
                print('DBD_S3_TIMING_LOG_UNAVAILABLE',flush=True)

class TimingPool:
    def __init__(self,pool,emit):self.pool,self.emit=pool,emit
    def __getattr__(self,name):return getattr(self.pool,name)
    def urlopen(self,method,url,*args,**kwargs):
        start=time.perf_counter()
        base={'event':'s3_http_timing','request_id':uuid.uuid4().hex,
              'method':method,'operation':'STAT' if method=='HEAD' else method,
              'path':urlsplit(url).path}
        body=kwargs.get('body')
        if isinstance(body,(bytes,bytearray)):base['request_bytes']=len(body)
        try:response=self.pool.urlopen(method,url,*args,**kwargs)
        except Exception as exc:
            self.emit({**base,'phase':'request_failed','elapsed_ms':round((time.perf_counter()-start)*1000,3),
                       'error_type':type(exc).__name__})
            raise
        base['http_status']=response.status
        headers_ms=(time.perf_counter()-start)*1000
        if kwargs.get('preload_content',True):
            self.emit({**base,'phase':'complete','elapsed_ms':round(headers_ms,3),
                       'response_bytes':len(response.data or b'')})
            return response
        self.emit({**base,'phase':'headers','elapsed_ms':round(headers_ms,3)})
        return TimedResponse(response,self.emit,base,start,headers_ms)

class TimedResponse:
    def __init__(self,response,emit,base,start,headers_ms):
        self.response,self.emit,self.base=response,emit,base
        self.start,self.headers_ms=start,headers_ms
        self.count=0;self.finished=False
    def __getattr__(self,name):return getattr(self.response,name)
    def finish(self,phase,error=None):
        if self.finished:return
        self.finished=True
        elapsed=(time.perf_counter()-self.start)*1000
        event={**self.base,'phase':phase,'elapsed_ms':round(elapsed,3),
               'body_ms':round(max(0,elapsed-self.headers_ms),3),'response_bytes':self.count}
        if error is not None:event['error_type']=type(error).__name__
        self.emit(event)
    def read(self,*args,**kwargs):
        try:data=self.response.read(*args,**kwargs)
        except Exception as exc:
            self.finish('body_failed',exc);raise
        self.count+=len(data or b'')
        amt=args[0] if args else kwargs.get('amt')
        if not data or amt is None:self.finish('body_complete')
        return data
    def stream(self,*args,**kwargs):
        try:
            for block in self.response.stream(*args,**kwargs):
                self.count+=len(block);yield block
        except Exception as exc:
            self.finish('body_failed',exc);raise
        else:self.finish('body_complete')
    def close(self):
        try:return self.response.close()
        finally:self.finish('closed')
    def release_conn(self):
        try:return self.response.release_conn()
        finally:self.finish('released')
    def __enter__(self):return self
    def __exit__(self,*args):self.close();self.release_conn()
