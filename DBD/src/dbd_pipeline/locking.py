"""Cross-process serialization for DBD's shared SQLite/output runtime."""
import os
import time
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def file_lock(path, poll_seconds=1.0, sleeper=time.sleep):
    """Hold an OS-level byte lock, releasing automatically if the process exits."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as stream:
        stream.seek(0, os.SEEK_END)
        if stream.tell() == 0:
            stream.write(b'\0')
            stream.flush()
        while True:
            stream.seek(0)
            try:
                if os.name == 'nt':
                    import msvcrt
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except (OSError, BlockingIOError):
                sleeper(max(0.1, float(poll_seconds)))
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def runtime_lock_path(state_path):
    """Return the single lock shared by pipeline CLI and EGP coordinators."""
    return Path(state_path).resolve().parent / 'pipeline.lock'
