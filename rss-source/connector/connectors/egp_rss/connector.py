from contextlib import closing
from pathlib import Path
import sqlite3
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from rss_pipeline.bundles import read_bundle
from rss_pipeline.identity import SOURCE
from core.models import (
    ConnectorDescriptor,
    ConnectorRunSummary,
    HealthResult,
    DiscoveryBatch,
    MaterializedRecord,
    RecordCandidate,
    RawArtifact,
    SourceRecord,
    build_artifact_id,
    build_artifact_storage_key,
    utc_now_iso,
)


class RSSConnector:
    def __init__(self, input_root, state_file):
        self.root = Path(input_root).resolve()
        self.state = Path(state_file).resolve()

    def describe(self):
        return ConnectorDescriptor(SOURCE, "1.0.0", frozenset({"rss-v1"}))

    def health_check(self):
        return HealthResult(
            self.root.is_dir() and self.state.is_file(),
            "RSS local queue",
            utc_now_iso(),
        )

    def scoped(self, db, ctx):
        return db.execute(
            """SELECT d.* FROM deliveries d WHERE day=? AND
            (NOT EXISTS (SELECT 1 FROM runs WHERE id=?) OR EXISTS (
            SELECT 1 FROM downloads w JOIN run_queries rq ON rq.q=w.q
            WHERE rq.run=? AND w.rid=d.rid AND w.version=d.version))
            ORDER BY rid,version""",
            (ctx.partition_key, ctx.run_id, ctx.run_id),
        ).fetchall()

    def discover(self, context, cursor):
        self.ctx = context
        candidates = []
        with closing(sqlite3.connect(self.state.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            for row in self.scoped(db, context):
                if row["status"] not in ("ready", "retry"):
                    continue
                rid, version = row["rid"], row["version"]
                candidates.append(
                    RecordCandidate(
                        rid,
                        "announcement",
                        str(self.root / context.partition_key / rid / version),
                    )
                )
        return DiscoveryBatch(tuple(candidates), None, True)

    def materialize(self, candidate, workspace):
        return self.load(self.ctx, Path(candidate.locator))

    def load(self, ctx, path):
        day = ctx.partition_key
        rid, version = path.parent.name, path.name
        if (
            ctx.source_id != SOURCE
            or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", day)
            or not re.fullmatch(r"[0-9]{11}-[A-Z0-9]{2}-[a-f0-9]{64}", rid)
            or not re.fullmatch(r"rv-[a-f0-9]{64}", version)
            or path.resolve() != self.root / day / rid / version
        ):
            raise ValueError("invalid RSS path")
        m, meta = read_bundle(path)
        artifacts, paths = [], {}
        for name, f in sorted(m["files"].items()):
            key = build_artifact_storage_key(
                source_id=SOURCE,
                partition_key=day,
                source_record_id=rid,
                record_version_id=version,
                logical_artifact_key=name,
            )
            aid = build_artifact_id(SOURCE, rid, version, name, f["sha256"])
            artifacts.append(
                RawArtifact(
                    aid,
                    SOURCE,
                    rid,
                    version,
                    name,
                    f["media_type"],
                    f["media_type"],
                    f["bytes"],
                    f["sha256"],
                    key,
                    m["completed_at"],
                    original_filename=name,
                )
            )
            paths[name] = path / name
        record = SourceRecord(
            SOURCE,
            rid,
            "announcement",
            version,
            day,
            ctx.partition_kind,
            ctx.run_id,
            m["completed_at"],
            tuple(artifacts),
            {
                **meta,
                "metadata_sha256": m["metadata_sha256"],
                "origins": {k: v["origins"] for k, v in m["files"].items()},
            },
        )
        return MaterializedRecord(record, paths)

    def finalize_run(self, context):
        return ConnectorRunSummary()
