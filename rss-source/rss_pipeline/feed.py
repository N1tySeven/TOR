import re
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit, urljoin
import requests
from defusedxml import ElementTree as ET
from defusedxml.common import DefusedXmlException
from .identity import announcement_id, business

ICT = timezone(timedelta(hours=7))
URL = "https://process.gprocurement.go.th/EPROCRssFeedWeb/egpannouncerss.xml"
# Preserve the request format of scraper/egp_scraper.py. TLS verification,
# redirect validation, rate limiting and retry handling remain enabled.
RSS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "th-TH,th;q=0.9,en;q=0.8",
    "Referer": "https://www.gprocurement.go.th/",
}


def allowed_url(url):
    p = urlsplit(url)
    return (
        p.scheme == "https"
        and (p.hostname or "").endswith(".gprocurement.go.th")
        and not p.username
        and p.port in (None, 443)
        and "\\" not in url
    )


def retry_seconds(value, attempt):
    base = min(3600, 180 * 2 ** min(5, attempt - 1))
    if not value:
        return base
    try:
        delay = (
            int(value)
            if value.isdigit()
            else parsedate_to_datetime(value).timestamp() - time.time()
        )
        return max(base, int(delay) + int(not value.isdigit()))
    except (TypeError, ValueError, OverflowError):
        return base


class Pause(Exception):
    def __init__(self, delay, reason):
        self.delay = delay
        super().__init__(reason)


class Live:
    def __init__(self, rss_interval=2.5, doc_interval=0.5):
        self.session = requests.Session()
        self.session.headers.update(RSS_HEADERS)
        self.rss_interval = rss_interval
        self.doc_interval = doc_interval
        self.next_rss = 0.0
        self.next_doc = 0.0

    def get(self, url):
        is_rss = "EPROCRssFeedWeb" in url
        for _ in range(5):
            if not allowed_url(url):
                raise ValueError("blocked URL")
            next_at = self.next_rss if is_rss else self.next_doc
            time.sleep(max(0, next_at - time.monotonic()))
            now = datetime.now(ICT)
            if "08:29" <= now.strftime("%H:%M") < "17:01":
                raise Pause(
                    (now.replace(hour=17, minute=1, second=1) - now).total_seconds(),
                    "window",
                )
            if is_rss:
                self.next_rss = time.monotonic() + self.rss_interval
            else:
                self.next_doc = time.monotonic() + self.doc_interval
            with self.session.get(
                url, timeout=(10, 30), allow_redirects=False, stream=True, verify=True
            ) as r:
                if r.is_redirect:
                    url = urljoin(url, r.headers["Location"])
                    continue
                if r.status_code == 429:
                    raise Pause(retry_seconds(r.headers.get("Retry-After"), 1), "429")
                if r.status_code != 200:
                    raise requests.HTTPError(str(r.status_code))
                buf = bytearray()
                for block in r.iter_content(65536):
                    buf.extend(block)
                    if len(buf) > 128 * 1024 * 1024:
                        raise ValueError("response too large")
                return bytes(buf)
        raise ValueError("redirect loop")

    def feed(self, q):
        params = {
            "anounceType": q["type"],
            "announceDate": q["day"].replace("-", ""),
        }
        if q.get("deptsub_id"):
            params["deptsubId"] = q["deptsub_id"]
        else:
            params["deptId"] = q["dept_id"]
        if q.get("method"):
            params["methodId"] = q["method"]
        return self.get(requests.Request("GET", URL, params=params).prepare().url)


def parse(q, raw):
    try:
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeError:
            text = raw.decode("cp874")
        channel = ET.fromstring(text).find("channel")
        if channel is None:
            raise ValueError()
    except (UnicodeError, ValueError, ET.ParseError, DefusedXmlException):
        return None, [], {}, "failed"
    count = (channel.findtext("countbyday") or "").strip()
    count = int(count) if re.fullmatch("[0-9]{1,10}", count) else None
    rows, groups, blocked = [], {}, set()
    for node in channel.findall("item"):
        fields = {
            k: (node.findtext(k) or "").strip()
            for k in ("title", "link", "description", "pubDate", "guid")
        }
        match = re.match(r"([0-9]{11})\b", fields["description"])
        item = {**q, **fields, "project_id": match[1] if match else ""}
        key = None
        item["enclosures"] = [e.get("url", "") for e in node.findall("enclosure")]
        try:
            key = announcement_id(item)
            if key in blocked:
                raise ValueError("identity_review")
            if not allowed_url(item["link"]):
                raise ValueError("invalid link")
            if fields["pubDate"]:
                try:
                    dt = datetime.fromisoformat(fields["pubDate"])
                except ValueError:
                    dt = parsedate_to_datetime(fields["pubDate"])
                if (dt if dt.tzinfo else dt.replace(tzinfo=ICT)).astimezone(
                    ICT
                ).date().isoformat() != q["day"]:
                    raise ValueError("pubDate mismatch")
            group = groups.setdefault(key, dict(item, links=[]))
            if business(group) != business(item):
                raise ValueError("identity_review")
            for url in [item["link"], *item["enclosures"]]:
                if not allowed_url(url):
                    raise ValueError("invalid enclosure")
                if url not in group["links"]:
                    group["links"].append(url)
            rows.append((item, None))
        except (TypeError, ValueError, OverflowError) as exc:
            if key:
                groups.pop(key, None)
                blocked.add(key)
            rows.append((item, str(exc)))
    status = (
        "complete"
        if count == len(rows) and not any(e for _, e in rows)
        else "coverage_gap"
    )
    return count, rows, groups, status
