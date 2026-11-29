#!/usr/bin/env python3
"""Data generation, validation and MQTT publishing CLI. Run from the repository root; see README.md."""

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.generation.common import read_events, read_csv
from ev_stream.generation.prepare import prepare
from ev_stream.generation.generate import generate
from ev_stream.generation.events import build, validate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command_parser = commands.add_parser("prepare")
    command_parser.add_argument(
        "--source", type=Path, default=ROOT / "data/assignment1"
    )
    command_parser.add_argument("--output", type=Path, default=ROOT / "data/prepared")
    command_parser = commands.add_parser("generate")
    command_parser.add_argument(
        "--stations", type=Path, default=ROOT / "data/prepared/stations_input.csv"
    )
    command_parser.add_argument("--output", type=Path, default=ROOT / "data/generated")
    command_parser.add_argument("--start", default="2026-09-14")
    command_parser.add_argument("--days", type=int, default=1)
    command_parser.add_argument("--seed", type=int, default=5339)
    command_parser.add_argument("--meter-every", type=int, default=5)
    command_parser = commands.add_parser("events")
    command_parser.add_argument(
        "--generated", type=Path, default=ROOT / "data/generated"
    )
    command_parser.add_argument("--output", type=Path, default=ROOT / "data/events")
    command_parser = commands.add_parser("validate")
    command_parser.add_argument(
        "--events", type=Path, default=ROOT / "data/events/events.jsonl.gz"
    )
    command_parser = commands.add_parser("publish")
    command_parser.add_argument(
        "--events", type=Path, default=ROOT / "data/events/demo_events.jsonl"
    )
    command_parser.add_argument(
        "--config", type=Path, default=ROOT / "config/mqtt.example.json"
    )
    command_parser.add_argument("--logdir", type=Path, required=True)
    command_parser.add_argument("--interval", type=float, default=0.11)
    command_parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume the same event file and logdir after interruption",
    )
    args = parser.parse_args()
    if args.command == "prepare":
        result = prepare(args.source, args.output)
    elif args.command == "generate":
        result = generate(
            args.stations,
            args.output,
            args.start,
            args.days,
            args.seed,
            args.meter_every,
        )
    elif args.command == "events":
        result = build(args.generated, args.output)
    elif args.command == "validate":
        result = validate(
            read_events(args.events),
            {
                row["station_id"]
                for row in read_csv(ROOT / "data/prepared/stations_input.csv")
            },
        )
    else:
        from ev_stream.publisher.publish import publish

        result = publish(
            args.events,
            json.loads(args.config.read_text()),
            args.logdir,
            args.interval,
            resume=args.resume,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
