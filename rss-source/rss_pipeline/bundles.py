import io
import json
import tempfile
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import is_zipfile

from core.models import utc_now_iso
from core.validation import safe_relative_file, sha256_file
from .identity import announcement_id, business, canonical, digest, version_id


def detect(data):
    if data.startswith(b"%PDF-") and b"%%EOF" in data[-4096:]:
        return ".pdf", "application/pdf"
    if data.startswith(b"PK") and is_zipfile(io.BytesIO(data)):
        return ".zip", "application/zip"
    html = data.lower()
    if (
        b"<html" in html[:2048]
        and b"</html>" in html
        and len(data) > 2000
        and not any(
            s in html
            for s in (
                b"request rejected",
                b"access denied",
                b"captcha",
                b"just a moment",
                b"<title>error",
            )
        )
    ):
        return ".html", "text/html"
    raise ValueError("unrecognized or incomplete document")


def fetch_files(links, cache, get):
    cache.mkdir(exist_ok=True, parents=True)
    files = {}
    for url in links:
        path = cache / digest(url.encode())
        checksum = path.with_suffix(".sha")
        if not (
            checksum.exists()
            and path.exists()
            and sha256_file(path) == checksum.read_text()
        ):
            data = get(url)
            detect(data)
            path.write_bytes(data)
            checksum.write_text(digest(data))
        files[url] = path.read_bytes()
    return files


def read_bundle(path):
    manifest = json.loads((path / "download-manifest.json").read_bytes())
    meta = json.loads((path / "rss-metadata.json").read_bytes())
    if (
        not (path / ".download-complete").is_file()
        or manifest["record"] != path.parent.name
        or manifest["version"] != path.name
        or meta["day"] != path.parents[1].name
        or manifest["metadata_sha256"] != digest(canonical(meta))
    ):
        raise ValueError("invalid bundle")
    hashes = {}
    for name, info in manifest["files"].items():
        p = safe_relative_file(path, name)
        if p.stat().st_size != info["bytes"] or sha256_file(p) != info["sha256"]:
            raise ValueError("artifact mismatch")
        ext, mime = detect(p.read_bytes())
        if name != info["sha256"] + ext or mime != info["media_type"]:
            raise ValueError("invalid artifact type")
        hashes[name] = info["sha256"]
    if not hashes or version_id(path.parent.name, hashes, meta) != path.name:
        raise ValueError("invalid version")
    return manifest, meta


def stage_bundle(item, files, root):
    rid = announcement_id(item)
    if not files:
        raise ValueError("empty bundle")
    meta = business(item)
    entries, content = {}, {}
    for url, data in files.items():
        ext, mime = detect(data)
        sha = digest(data)
        name = sha + ext
        p = urlsplit(url)
        source = f"{p.scheme}://{p.hostname}/" if p.hostname else "fixture"
        entry = entries.setdefault(
            name, {"bytes": len(data), "sha256": sha, "media_type": mime, "origins": []}
        )
        entry["origins"].append({"origin": source, "url_sha256": digest(url.encode())})
        content[name] = data
    version = version_id(rid, {k: v["sha256"] for k, v in entries.items()}, meta)
    final = root / meta["day"] / rid / version
    if final.exists():
        read_bundle(final)
        return final
    partial = root / ".partial"
    partial.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(dir=partial))
    for name, data in content.items():
        (tmp / name).write_bytes(data)
    (tmp / "rss-metadata.json").write_bytes(canonical(meta))
    manifest = {
        "record": rid,
        "version": version,
        "files": entries,
        "completed_at": utc_now_iso(),
        "metadata_sha256": digest(canonical(meta)),
    }
    (tmp / "download-manifest.json").write_bytes(canonical(manifest))
    (tmp / ".download-complete").write_text(manifest["completed_at"])
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp.rename(final)
    return final
