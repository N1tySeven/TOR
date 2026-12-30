"""SQLite-only HTTP timeout and bounded retry; raw client settings are unchanged."""
from copy import copy
from datetime import datetime, timezone
import json
from pathlib import PurePosixPath
from urllib3 import Timeout


class SQLiteHTTP:
    def __init__(self, pool):
        self.pool = pool

    def __getattr__(self, name):
        return getattr(self.pool, name)

    def urlopen(self, method, url, *args, **kwargs):
        # One Timeout per request: multipart workers must not share mutable timers.
        kwargs['timeout'] = Timeout(connect=30, read=120)
        return self.pool.urlopen(method, url, *args, **kwargs)

    def clear(self):
        # The original Minio client owns this shared pool, not its scoped copy.
        pass


def sqlite_client(client):
    if not hasattr(client, '_http'):
        return client  # non-network storage doubles have no HTTP timeout
    scoped = copy(client)
    scoped._http = SQLiteHTTP(client._http)
    return scoped


def retry_policy(log_path, partition):
    from .storage import storage_timeout_retry
    warned = False

    def log_retry(event):
        nonlocal warned
        value = {'at': datetime.now(timezone.utc).isoformat(), 'phase': 'structured', **event}
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            with log_path.open('a', encoding='utf-8') as stream:
                stream.write(json.dumps(value, ensure_ascii=False) + '\n')
        except OSError:
            if not warned:
                warned = True
                print('DBD_SQLITE_IO_LOG_UNAVAILABLE', flush=True)
        print('DBD_SQLITE_IO_RETRY ' + json.dumps(value), flush=True)

    def run(call, *, operation, object_key):
        return storage_timeout_retry(call, operation='sqlite_' + operation,
            record_id=partition, artifact=PurePosixPath(object_key).name, on_retry=log_retry)
    return run
