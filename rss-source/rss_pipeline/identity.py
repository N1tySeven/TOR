import hashlib
import json
import re
from datetime import date
from urllib.parse import urlsplit, parse_qsl
from core.models import build_record_version_id

SOURCE = "egp-rss"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode()


def announcement_id(item):
    pid, kind = item["project_id"], item["type"]
    if not re.fullmatch("[0-9]{11}", pid) or not re.fullmatch("[A-Z0-9]{2}", kind):
        raise ValueError("invalid identity")
    day = date.fromisoformat(item["day"]).isoformat()
    key = item.get("guid") or item.get("link")
    if not key or any(
        re.search("token|signature|expires|session|credential", k, re.IGNORECASE)
        for k, _ in parse_qsl(urlsplit(key).query)
    ):
        raise ValueError("identity_review")
    identity = [
        pid,
        kind,
        item["dept_id"],
        day,
        "guid" if item.get("guid") else "url",
        key,
    ]
    return f"{pid}-{kind}-{digest(canonical(identity))}"


def business(item):
    return {
        k: item.get(k, "")
        for k in ("project_id", "type", "dept_id", "day", "title", "description")
    }


def version_id(record_id, files, metadata):
    return build_record_version_id(
        SOURCE,
        record_id,
        "rss-v1",
        [*files.items(), ("metadata", digest(canonical(business(metadata))))],
    )
