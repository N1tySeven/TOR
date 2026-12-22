import json
import re
import sqlite3
from datetime import date
from .feed import parse
from .identity import canonical, digest


def connect(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript("""
    PRAGMA foreign_keys=ON;
    CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY,day TEXT,mode TEXT,report TEXT);
    CREATE TABLE IF NOT EXISTS queries(
        id TEXT PRIMARY KEY, params TEXT,status TEXT DEFAULT 'pending',
        tries INTEGER DEFAULT 0,next_retry_at REAL DEFAULT 0,error TEXT);
    CREATE TABLE IF NOT EXISTS run_queries(run TEXT,q TEXT,PRIMARY KEY(run,q));
    CREATE TABLE IF NOT EXISTS attempts(id INTEGER PRIMARY KEY,q TEXT,at TEXT DEFAULT CURRENT_TIMESTAMP,
        expected INTEGER,received INTEGER,parsed INTEGER,skipped INTEGER,status TEXT);
    CREATE TABLE IF NOT EXISTS sightings(attempt INTEGER,item TEXT,error TEXT);
    CREATE TABLE IF NOT EXISTS downloads(id INTEGER PRIMARY KEY,q TEXT,attempt INTEGER,rid TEXT,
        item TEXT,status TEXT DEFAULT 'pending',tries INTEGER DEFAULT 0,next_retry_at REAL DEFAULT 0,
        error TEXT,version TEXT,UNIQUE(attempt,rid));
    CREATE INDEX IF NOT EXISTS by_query ON downloads(q,status);
    CREATE INDEX IF NOT EXISTS by_delivery ON downloads(rid,version,q);
    CREATE INDEX IF NOT EXISTS by_attempt ON attempts(q,id);
    CREATE TABLE IF NOT EXISTS deliveries(day TEXT,rid TEXT,version TEXT,status TEXT DEFAULT 'ready',
        error TEXT,PRIMARY KEY(rid,version));
    CREATE TABLE IF NOT EXISTS events(at TEXT DEFAULT CURRENT_TIMESTAMP,job TEXT,status TEXT,error TEXT);
    CREATE TABLE IF NOT EXISTS cooldown(until REAL,reason TEXT);
    """)
    return db


def plan_queries(day, departments, types, method=None):
    if date.fromisoformat(day).isoformat() != day or not departments or not types:
        raise ValueError("expected ISO date and non-empty scope")
    invalid = [d for d in departments if not re.fullmatch("[0-9]{4,5}", d)]
    if invalid:
        raise ValueError(f"Unsupported deptId (expected 4-5 digits): {invalid}")
    if any(not re.fullmatch("[0-9A-Z]{2}", t) for t in types) or (
        method and not re.fullmatch("[0-9]{2}", method)
    ):
        raise ValueError("invalid filter")
    return [
        {
            "day": day,
            "dept_id": d,
            "deptsub_id": "",
            "type": t,
            "method": method or "",
            "filter_version": 1,
        }
        for d in dict.fromkeys(departments)
        for t in dict.fromkeys(types)
    ]


def plan_subdept_queries(day, dept_id, sub_depts, types, method=None):
    """Plan sub-department queries while keeping parent dept_id for announcement_id dedupe."""
    if date.fromisoformat(day).isoformat() != day or not sub_depts or not types:
        raise ValueError("expected ISO date and non-empty scope")
    if not re.fullmatch(r"[A-Za-z]?[0-9]{1,32}", dept_id or ""):
        raise ValueError(f"Unsupported deptId: {dept_id}")
    invalid = [s for s in sub_depts if not re.fullmatch(r"[A-Za-z]?[0-9]{4,20}", s)]
    if invalid:
        raise ValueError(f"Unsupported deptsubId (expected 4-20 chars): {invalid}")
    if any(not re.fullmatch("[0-9A-Z]{2}", t) for t in types) or (
        method and not re.fullmatch("[0-9]{2}", method)
    ):
        raise ValueError("invalid filter")
    return [
        {
            "day": day,
            "dept_id": dept_id,
            "deptsub_id": s,
            "type": t,
            "method": method or "",
            "filter_version": 1,
        }
        for s in dict.fromkeys(sub_depts)
        for t in dict.fromkeys(types)
    ]


def query_key(q):
    return digest(canonical(q))


def register(db, q):
    key = query_key(q)
    db.execute(
        "INSERT OR IGNORE INTO queries(id,params) VALUES (?,?)", (key, json.dumps(q))
    )
    return key


def save_feed(db, query, xml):
    count, rows, groups, status = parse(query, xml)
    with db:
        key = register(db, query)
        skipped = sum(e is not None for _, e in rows)
        attempt = db.execute(
            """INSERT INTO attempts(q,expected,received,parsed,skipped,status)
            VALUES(?,?,?,?,?,?)""",
            (key, count, len(rows), len(rows) - skipped, skipped, status),
        ).lastrowid
        db.executemany(
            "INSERT INTO sightings VALUES(?,?,?)",
            [(attempt, json.dumps(item), err) for item, err in rows],
        )
        db.executemany(
            "INSERT INTO downloads(q,attempt,rid,item) VALUES(?,?,?,?)",
            [(key, attempt, rid, json.dumps(item)) for rid, item in groups.items()],
        )
        db.execute(
            "UPDATE queries SET status=?,error=?,next_retry_at=0 WHERE id=?",
            (status, "invalid XML" if status == "failed" else None, key),
        )
