"""Select a geographically spread 16-station presentation from original events.

AI-assisted demo preparation; no station, event payload, ID or time is fabricated.
This is a selected complete-session subset, not all traffic from the time window.
"""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import math
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.generation.common import (
    AEST,
    digest,
    read_csv,
    read_events,
    write_events,
    write_json,
)
from ev_stream.generation.events import sequence, validate


def prepare(count=16):
    if not 2 <= count <= 50:
        raise ValueError("Select 2..50 stations for a bounded presentation")
    source_path = ROOT / "data/events/events.jsonl.gz"
    source = list(read_events(source_path))
    date = "2026-09-14"
    lo = (
        datetime.fromisoformat(date + "T09:00:00")
        .replace(tzinfo=AEST)
        .astimezone(timezone.utc)
        .isoformat()
    )
    hi = (
        datetime.fromisoformat(date + "T13:00:00")
        .replace(tzinfo=AEST)
        .astimezone(timezone.utc)
        .isoformat()
    )
    sessions = defaultdict(list)
    prices = defaultdict(list)
    for e in source:
        (
            sessions[e["session_id"]] if e["session_id"] else prices[e["station_id"]]
        ).append(e)
    candidates = []
    for sid, rows in sessions.items():
        start = next((e for e in rows if e["event_type"] == "session_start"), None)
        end = next((e for e in rows if e["event_type"] == "session_end"), None)
        meters = sum(e["event_type"] == "meter" for e in rows)
        if (
            start
            and end
            and lo <= start["event_time"]
            and end["event_time"] < hi
            and 3 <= meters <= 8
        ):
            candidates.append(
                (
                    start["event_time"],
                    end["event_time"],
                    start["station_id"],
                    start["connector_id"],
                    sid,
                )
            )
    candidates.sort()
    pair = None
    for i, a in enumerate(candidates):
        for b in candidates[i + 1 :]:
            if b[0] >= a[1]:
                break
            if a[2] == b[2] and a[3] != b[3]:
                pair = (a, b)
                break
        if pair:
            break
    if pair is None:
        raise ValueError("No overlapping complete-session pair within the window")
    by_station = defaultdict(list)
    for c in candidates:
        by_station[c[2]].append(c)
    metadata = {
        r["station_id"]: r
        for r in read_csv(ROOT / "data/prepared/station_metadata.csv")
    }
    selected = [pair[0][2]]

    def distance(a, b):
        # Equirectangular distance is sufficient for spatially spread selection,
        # not claimed as a road distance or a site-identity matching method.
        x, y = metadata[a], metadata[b]
        lat1, lat2 = map(float, (x["latitude"], y["latitude"]))
        lon1, lon2 = map(float, (x["longitude"], y["longitude"]))
        return (lat1 - lat2) ** 2 + (
            (lon1 - lon2) * math.cos(math.radians((lat1 + lat2) / 2))
        ) ** 2

    while len(selected) < count:
        rest = sorted(set(by_station) - set(selected))
        if not rest:
            raise ValueError("Insufficient eligible stations")
        selected.append(
            max(
                rest, key=lambda sid: (min(distance(sid, old) for old in selected), sid)
            )
        )
    chosen = [pair[0][4], pair[1][4]]
    for station in selected[1:]:
        # Prefer early starts and short curves so the map and metrics develop
        # during a bounded replay. Keep every reading in each chosen session.
        chosen.append(
            min(by_station[station], key=lambda c: (c[0], len(sessions[c[4]]), c[4]))[4]
        )
    picked = [e for sid in chosen for e in sessions[sid]]
    bootstrap = []
    for station in selected:
        initial = [e for e in prices[station] if e["event_time"] <= lo]
        if not initial:
            raise ValueError("No original initial price for " + station)
        bootstrap.append(initial[-1])
        picked.extend(e for e in prices[station] if lo < e["event_time"] < hi)
    picked.extend(bootstrap)
    events = sequence(picked)
    result = validate(events, set(metadata))
    expected = {
        e["event_id"]: {k: v for k, v in e.items() if k != "sequence"} for e in source
    }
    assert all(
        {k: v for k, v in e.items() if k != "sequence"} == expected[e["event_id"]]
        for e in events
    )
    path = ROOT / "data/events/presentation_events.jsonl"
    manifest_path = ROOT / "data/events/presentation_manifest.json"
    if path.exists() or manifest_path.exists():
        raise FileExistsError(
            "Presentation outputs already exist; no files overwritten"
        )
    write_events(path, events)
    manifest = dict(
        purpose="larger visual presentation, separate from the unchanged 30-event acceptance fixture",
        source="data/events/events.jsonl.gz",
        source_sha256=digest(source_path),
        event_file="data/events/presentation_events.jsonl",
        event_file_sha256=digest(path),
        main_window_local=f"{date} 09:00 <= t < 13:00 fixed AEST UTC+10",
        main_window_utc=dict(start=lo, end_exclusive=hi),
        selection=f"{count} geographically spread eligible stations, one complete session each plus one overlapping connector session at the anchor station; all source price changes within the window",
        not_all_window_traffic=True,
        bootstrap_price_event_ids=[e["event_id"] for e in bootstrap],
        bootstrap_note="Original last-known price at/before 09:00; source times retained even when before the main window. This initializes prices, not unknown active occupancy.",
        excluded_sessions_note="Other sessions, including sessions crossing the window boundary, are not part of this selected-session demonstration; no full-window occupancy claim is made.",
        station_ids=selected,
        session_ids=chosen,
        validation=result,
        payloads_event_ids_and_event_times_unchanged=True,
        sequence_renumbered=True,
        energy_kwh=str(
            sum(
                (
                    Decimal(str(e["payload"]["energy_kwh"]))
                    for e in events
                    if e["event_type"] == "session_end"
                ),
                Decimal(0),
            )
        ),
        cost_aud=str(
            sum(
                (
                    Decimal(str(e["payload"]["cost_aud"]))
                    for e in events
                    if e["event_type"] == "session_end"
                ),
                Decimal(0),
            )
        ),
    )
    write_json(manifest_path, manifest)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stations", type=int, default=16)
    prepare(parser.parse_args().stations)
