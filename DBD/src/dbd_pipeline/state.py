"""Durable tax registry and immutable checks, separate from the input database."""
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta

def now(): return datetime.now(timezone.utc).isoformat(timespec='seconds')

class State:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        with self.connect() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS companies(tax_id TEXT PRIMARY KEY, latest_hash TEXT,
                    checked_at TEXT, last_status TEXT);
                CREATE TABLE IF NOT EXISTS successful_tax_ids(
                    tax_id TEXT PRIMARY KEY,
                    profile_hash TEXT NOT NULL,
                    first_success_at TEXT NOT NULL,
                    last_checked_at TEXT NOT NULL,
                    last_observation_id TEXT NOT NULL,
                    fetch_count INTEGER NOT NULL DEFAULT 1
                );
                CREATE TABLE IF NOT EXISTS sources(tax_id TEXT, source TEXT,
                    PRIMARY KEY(tax_id,source));
                CREATE TABLE IF NOT EXISTS versions(tax_id TEXT, hash TEXT, first_seen TEXT,
                    artifact_dir TEXT, PRIMARY KEY(tax_id,hash));
                CREATE TABLE IF NOT EXISTS checks(id INTEGER PRIMARY KEY, tax_id TEXT,
                    checked_at TEXT, status TEXT, hash TEXT, artifact_dir TEXT, error TEXT);
            ''')
            columns = {row[1] for row in db.execute('PRAGMA table_info(checks)')}
            if 'error_category' not in columns:
                db.execute('ALTER TABLE checks ADD COLUMN error_category TEXT')
            if 'http_status' not in columns:
                db.execute('ALTER TABLE checks ADD COLUMN http_status INTEGER')
            if 'retryable' not in columns:
                db.execute('ALTER TABLE checks ADD COLUMN retryable INTEGER NOT NULL DEFAULT 0')
            db.execute('CREATE INDEX IF NOT EXISTS idx_companies_latest_tax '
                       'ON companies(latest_hash, tax_id)')
            db.execute('CREATE INDEX IF NOT EXISTS idx_companies_status_tax '
                       'ON companies(last_status, tax_id)')
            db.execute('CREATE INDEX IF NOT EXISTS idx_checks_tax_id '
                       'ON checks(tax_id, id)')
            db.execute('CREATE INDEX IF NOT EXISTS idx_checks_artifact ON checks(artifact_dir)')

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        try:
            with db: yield db
        finally: db.close()

    def register(self, tax_ids, source):
        with self.connect() as db:
            for tax in tax_ids:
                db.execute('INSERT OR IGNORE INTO companies(tax_id) VALUES (?)', (tax,))
                db.execute('INSERT OR IGNORE INTO sources VALUES (?,?)', (tax, source))

    def latest(self, tax):
        with self.connect() as db:
            row = db.execute('SELECT latest_hash FROM companies WHERE tax_id=?', (tax,)).fetchone()
        return row[0] if row else None

    def select(self, mode, days=30):
        condition, params = '', ()
        if mode == 'new': condition = 'WHERE latest_hash IS NULL'
        elif mode == 'retry': condition = "WHERE last_status='failed'"
        elif mode == 'retry_transport':
            condition = """WHERE last_status='failed' AND EXISTS (
                SELECT 1 FROM checks latest_check
                WHERE latest_check.tax_id=companies.tax_id
                  AND latest_check.status='failed'
                  AND latest_check.id=(SELECT MAX(id) FROM checks newest
                                      WHERE newest.tax_id=companies.tax_id)
                  AND latest_check.retryable=1)"""
        elif mode == 'due':
            condition = 'WHERE checked_at IS NULL OR checked_at < ?'
            params = ((datetime.now(timezone.utc) - timedelta(days=days)).isoformat(),)
        elif mode != 'refresh': raise ValueError('Unknown fetch mode')
        with self.connect() as db:
            return [r[0] for r in db.execute('SELECT tax_id FROM companies ' + condition + ' ORDER BY tax_id', params)]

    def success(self, tax, digest, checked_at, directory, profile_hash=None):
        with self.connect() as db:
            existing = db.execute('SELECT status FROM checks WHERE artifact_dir=?', (directory,)).fetchone()
            if existing: return existing[0]
            row = db.execute('SELECT latest_hash,checked_at FROM companies WHERE tax_id=?', (tax,)).fetchone()
            previous = row[0] if row else None
            registry = db.execute(
                'SELECT profile_hash,last_checked_at FROM successful_tax_ids WHERE tax_id=?',
                (tax,),
            ).fetchone()
            comparison_previous = registry[0] if registry and profile_hash is not None else previous
            comparison_value = profile_hash if profile_hash is not None else digest
            status = 'new' if comparison_previous is None else (
                'unchanged' if comparison_previous == comparison_value else 'changed'
            )
            db.execute('INSERT OR IGNORE INTO companies(tax_id) VALUES (?)', (tax,))
            db.execute('INSERT OR IGNORE INTO versions VALUES (?,?,?,?)', (tax,digest,checked_at,directory))
            if not row or row[1] is None or checked_at >= row[1]:
                db.execute('UPDATE companies SET latest_hash=?,checked_at=?,last_status=? WHERE tax_id=?',
                           (digest,checked_at,status,tax))
            db.execute('INSERT INTO checks(tax_id,checked_at,status,hash,artifact_dir) VALUES (?,?,?,?,?)',
                       (tax,checked_at,status,digest,directory))
            if registry is None:
                db.execute(
                    '''INSERT INTO successful_tax_ids
                       (tax_id,profile_hash,first_success_at,last_checked_at,last_observation_id,fetch_count)
                       VALUES (?,?,?,?,?,1)''',
                    (tax, comparison_value, checked_at, checked_at, directory,)
                )
            else:
                last_checked = registry[1]
                if checked_at >= last_checked:
                    db.execute(
                        '''UPDATE successful_tax_ids
                           SET profile_hash=?, last_checked_at=?, last_observation_id=?, fetch_count=fetch_count+1
                           WHERE tax_id=?''',
                        (comparison_value, checked_at, directory, tax),
                    )
                else:
                    db.execute(
                        'UPDATE successful_tax_ids SET fetch_count=fetch_count+1 WHERE tax_id=?',
                        (tax,),
                    )
        return status

    def observed(self, directory):
        with self.connect() as db:
            return db.execute('SELECT 1 FROM checks WHERE artifact_dir=?', (directory,)).fetchone() is not None

    def failure(self, tax, error, category='unexpected_error', http_status=None, retryable=False):
        with self.connect() as db:
            db.execute("UPDATE companies SET last_status='failed' WHERE tax_id=?", (tax,))
            db.execute("""INSERT INTO checks(tax_id,checked_at,status,error,error_category,http_status,retryable)
                         VALUES (?,?,'failed',?,?,?,?)""",
                       (tax, now(), error, category, http_status, int(retryable)))
