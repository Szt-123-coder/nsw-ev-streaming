"""Database initialization, offline import and analytics CLI."""

import argparse
import json
import sys
from collections import Counter
from itertools import islice
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.storage.store import EventStore, DEFAULT_DB


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init")
    load = sub.add_parser("load")
    load.add_argument(
        "--events", type=Path, default=ROOT / "data/events/events.jsonl.gz"
    )
    sub.add_parser("summary")
    args = parser.parse_args()
    with EventStore(args.db) as store:
        result = {}
        if args.command == "load":
            import gzip

            opener = gzip.open if args.events.suffix == ".gz" else open
            counts = Counter()
            with opener(args.events, "rt", encoding="utf-8") as f:
                while batch := list(islice(f, 1000)):
                    counts.update(
                        r["status"]
                        for r in store.ingest_many(
                            batch, source="offline:" + args.events.name
                        )
                    )
            with store._lock:
                store.con.execute("ANALYZE a2.events")
            result["import"] = dict(counts)
        result.update(
            database=str(args.db), metrics=store.metrics(), checks=store.checks()
        )
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
