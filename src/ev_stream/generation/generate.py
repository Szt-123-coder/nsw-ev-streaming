"""Run the unmodified instructor generator only after validating wholesale coverage."""

import csv
import importlib.util
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from .common import ROOT, digest, read_csv, write_json


def generate(stations, output, start="2026-09-14", days=1, seed=5339, meter_every=5):
    stations, output = Path(stations), Path(output)
    if days < 1 or meter_every < 1:
        raise ValueError("days and meter_every must be positive integers")
    start_time = datetime.fromisoformat(start)
    if start_time.hour or start_time.minute or start_time.second or start_time.tzinfo:
        raise ValueError("Generation starts at a naive local midnight YYYY-MM-DD")
    script = ROOT / "vendor/dataset_generator/generate_dataset.py"
    spec = importlib.util.spec_from_file_location("instructor_generator", script)
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    hourly = gen.load_wholesale_hourly(
        start_time,
        start_time + timedelta(days=days),
        "NSW1",
        str(output / "aemo_cache"),
    )
    needed = {start_time + timedelta(hours=h) for h in range(days * 24)}
    missing = needed - set(hourly)
    if missing:
        raise ValueError(
            f"{len(missing)} wholesale hours missing; choose a complete historical period"
        )
    command = [
        sys.executable,
        str(script),
        "--stations",
        str(stations),
        "--start",
        start,
        "--days",
        str(days),
        "--seed",
        str(seed),
        "--meter-every",
        str(meter_every),
        "--out",
        str(output),
    ]
    subprocess.run(command, check=True)
    files = [
        "stations.csv",
        "prices_hourly.csv",
        "sessions.csv",
        "session_metering.csv",
    ]
    result = dict(
        start=start,
        days=days,
        seed=seed,
        meter_every_minutes=meter_every,
        region="NSW1",
        generator_sha256=digest(script),
        station_input_sha256=digest(stations),
        model_clock="Fixed AEST UTC+10; converted to UTC when events are built; no daylight-saving interpretation",
        source_url=gen.AEMO_URL.format(ym=start_time.strftime("%Y%m"), region="NSW1"),
        wholesale_requested_hours=len(needed),
        wholesale_missing_hours=0,
        wholesale_cache_sha256={
            p.name: digest(p) for p in sorted((output / "aemo_cache").glob("*.csv"))
        },
        generated_files={
            n: {"sha256": digest(output / n), "rows": len(read_csv(output / n))}
            for n in files
        },
    )
    write_json(output / "generation_manifest.json", result)
    return result
