import argparse
import os
from contextlib import nullcontext
from .config import load
from .state import State
from .collection import day, fetch, sync
from .locking import file_lock, runtime_lock_path

def main(argv=None):
    parser = argparse.ArgumentParser(description='DBD registry, versioned collection and ingestion')
    parser.add_argument('--config')
    sub = parser.add_subparsers(dest='command', required=True)
    for command in ('fetch', 'ingest'):
        p = sub.add_parser(command)
        p.add_argument('date', nargs='?')
        if command == 'fetch':
            p.add_argument(
                '--input',
                help='EGP structured SQLite, registry SQLite, or legacy CSV registration input',
            )
            p.add_argument('--input-limit', type=int, default=0,
                           help='Limit CSV or EGP SQLite input rows synced and fetched')
            p.add_argument('--input-manifest',
                           help='Optional e-GP Cleaner manifest for --input jp_no.csv')
            p.add_argument('--mode', choices=['new','refresh','retry','retry_transport','due'], default='new')
            p.add_argument('--limit', type=int, default=0)
            p.add_argument('--tax-id')
            p.add_argument('--days', type=int, default=30)
            p.add_argument('--batch-size', type=int, default=0,
                           help='Serial batch size; enables checkpoint/resume')
            p.add_argument('--checkpoint', help='Checkpoint JSON path')
            p.add_argument('--max-retries', type=int, default=0,
                           help='Retries for transport errors per tax ID')
            p.add_argument('--backoff-base', type=float, default=1.0,
                           help='Initial retry backoff in seconds')
    clean_parser = sub.add_parser('clean', help='Clean observations into date-separated SQLite')
    clean_parser.add_argument('date', nargs='?', help='Date to process; default is all dates')
    sub.add_parser('sync').add_argument('--input', help='SQLite database or CSV')
    sub.add_parser('check-storage')
    args = parser.parse_args(argv)
    try:
        cfg = load(args.config)
        if getattr(args, 'input', None):
            from pathlib import Path
            cfg['database'] = Path(args.input).resolve()
        if args.command == 'check-storage':
            from .storage import sink_for
            sink = sink_for(cfg)
            # Read-only authentication probe; creating buckets is an ingest action.
            if cfg['storage']['backend'] == 'minio':
                exists = sink.client.bucket_exists(sink.bucket)
                print(f"Authenticated: {cfg['storage']['endpoint']} bucket={sink.bucket} exists={exists}")
            else: print(sink.health_check().message)
            return 0
        mutating_commands = {'fetch', 'ingest', 'clean', 'sync'}
        already_locked = os.environ.get('DBD_HANDOFF_LOCK_HELD') == '1'
        lock = (file_lock(runtime_lock_path(cfg['state']))
                if args.command in mutating_commands and not already_locked
                else nullcontext())
        with lock:
            if args.command == 'clean':
                import json
                from .sqlite_export import import_dates
                summaries = import_dates(cfg['output'], cfg['structured_output'], day(args.date) if args.date else None)
                print(json.dumps(summaries, ensure_ascii=False, indent=2))
                return 0
            if args.command == 'ingest':
                from .storage import ingest
                return ingest(cfg, day(args.date))
            state = State(cfg['state'])
            if args.command == 'sync':
                print(sync(state, cfg['database']))
                return 0
            if (args.limit < 0 or args.input_limit < 0 or args.days < 0 or cfg['delay_seconds'] < 0 or
                    args.batch_size < 0 or args.max_retries < 0 or args.backoff_base < 0):
                raise ValueError('Negative option')
            return fetch(cfg, state, day(args.date), args.mode, args.limit, args.tax_id,
                         args.days, args.batch_size, args.checkpoint,
                         args.max_retries, args.backoff_base, args.input_limit,
                         input_manifest=args.input_manifest)
    except Exception as exc:
        print('Pipeline failed: ' + type(exc).__name__)
        return 1
