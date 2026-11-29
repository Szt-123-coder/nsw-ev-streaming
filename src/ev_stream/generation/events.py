"""Build deterministic event-time streams, validate lifecycles and export a short demo."""

from collections import Counter
from decimal import Decimal
from datetime import datetime
import math
from pathlib import Path
from .common import (
    read_csv,
    write_events,
    write_json,
    event_id,
    utc,
    read_events,
    digest,
)

# Prices first; for a connector, finish an older session before a new one.
# Within a session: start -> meter -> end (including zero idle-time ties).
PRIORITY = {"price_update": 0, "session_start": 1, "meter": 2, "session_end": 3}


def make_event(
    kind, ts, sid, payload, session_id=None, connector_id=None, started=None
):
    e = dict(
        schema_version="1.0",
        event_type=kind,
        event_time=utc(ts),
        station_id=sid,
        session_id=session_id,
        connector_id=connector_id,
        session_start_time=utc(started or ts) if session_id else None,
        payload=payload,
    )
    e["event_id"] = event_id(e)
    return e


def order_key(e):
    return (
        e["event_time"],
        0 if e["event_type"] == "price_update" else 1,
        e["station_id"],
        e["connector_id"] or 0,
        e["session_start_time"] or "",
        PRIORITY[e["event_type"]],
        e["session_id"] or "",
        e["event_id"],
    )


def sequence(events):
    return [dict(e, sequence=i) for i, e in enumerate(sorted(events, key=order_key), 1)]


def build(generated, output):
    generated, output = Path(generated), Path(output)
    events = []
    last = {}
    skipped = 0
    prices = read_csv(generated / "prices_hourly.csv")
    for row in sorted(prices, key=lambda r: (utc(r["ts"]), r["station_id"])):
        sid = row["station_id"]
        price = Decimal(row["price_per_kwh"])
        if sid in last and last[sid] == price:
            skipped += 1
            continue
        last[sid] = price
        events.append(
            make_event(
                "price_update",
                row["ts"],
                sid,
                {
                    "price_per_kwh": float(price),
                    "wholesale_per_kwh": float(row["wholesale_per_kwh"]),
                    "currency": "AUD",
                },
            )
        )
    session_rows = read_csv(generated / "sessions.csv")
    start_times = {r["session_id"]: r["start_ts"] for r in session_rows}
    for r in session_rows:
        common = (r["session_id"], int(r["connector_id"]))
        # Starts deliberately contain no future end time/energy/outcome.
        start = {
            "vehicle_model": r["vehicle_model"],
            "price_per_kwh": float(r["price_per_kwh"]),
            "currency": "AUD",
        }
        end = {
            k: float(r[k])
            for k in (
                "charge_minutes",
                "energy_kwh",
                "avg_kw",
                "peak_kw",
                "price_per_kwh",
                "cost_aud",
            )
        }
        end["charge_end_time"] = utc(r["charge_end_ts"])
        end["currency"] = "AUD"
        events.append(
            make_event("session_start", r["start_ts"], r["station_id"], start, *common)
        )
        events.append(
            make_event(
                "session_end",
                r["end_ts"],
                r["station_id"],
                end,
                *common,
                started=r["start_ts"]
            )
        )
    for r in read_csv(generated / "session_metering.csv"):
        payload = {
            k: float(r[k])
            for k in ("voltage_v", "current_a", "power_kw", "energy_kwh", "soc_pct")
        }
        events.append(
            make_event(
                "meter",
                r["ts"],
                r["station_id"],
                payload,
                r["session_id"],
                int(r["connector_id"]),
                started=start_times[r["session_id"]],
            )
        )
    events = sequence(events)
    summary = validate(
        events, {r["station_id"] for r in read_csv(generated / "stations.csv")}
    )
    summary.update(
        raw_hourly_prices=len(prices),
        unchanged_prices_removed=skipped,
        input_sha256={
            n: digest(generated / n)
            for n in ["prices_hourly.csv", "sessions.csv", "session_metering.csv"]
        },
    )
    write_events(output / "events.jsonl.gz", events)
    # One full session + preceding initial price + next real price change, if available.
    starts = {e["session_id"]: e for e in events if e["event_type"] == "session_start"}
    metered = Counter(e["session_id"] for e in events if e["event_type"] == "meter")
    candidates = [sid for sid in starts if metered[sid] >= 3]
    if not candidates:
        raise ValueError(
            "No session with >=3 meter points; increase generation duration or frequency"
        )
    sid = min(candidates, key=lambda x: (metered[x], starts[x]["event_time"], x))
    chosen = [e for e in events if e["session_id"] == sid]
    station = starts[sid]["station_id"]
    t = starts[sid]["event_time"]
    station_prices = [
        e
        for e in events
        if e["station_id"] == station and e["event_type"] == "price_update"
    ]
    before = [e for e in station_prices if e["event_time"] <= t]
    end_time = max(e["event_time"] for e in chosen)
    if before:
        chosen.append(before[-1])
    after = [e for e in station_prices if e["event_time"] > end_time]
    if after:
        chosen.append(after[0])
    demo = sequence(chosen)
    validate(demo, {station})
    write_events(output / "demo_events.jsonl", demo)
    examples = {k: next(e for e in demo if e["event_type"] == k) for k in PRIORITY}
    write_json(output / "message_examples.json", examples)
    summary.update(
        demo_events=len(demo),
        demo_session_id=sid,
        demo_station_id=station,
        full_stream_minimum_replay_seconds=max(0, len(events) - 1) * 0.1,
    )
    write_json(output / "event_validation.json", summary)
    return summary


def validate(events, known_stations=None):
    ids = set()
    previous = None
    prices = {}
    active = {}
    sessions = {}
    last_energy = {}
    counts = Counter()
    for i, e in enumerate(events, 1):
        if e.get("schema_version") != "1.0" or e.get("event_type") not in PRIORITY:
            raise ValueError("Unsupported event schema/type")
        if (
            e.get("sequence") != i
            or e.get("event_id") != event_id(e)
            or e["event_id"] in ids
        ):
            raise ValueError(
                "Invalid sequence or duplicate/content-mismatched event ID"
            )
        ids.add(e["event_id"])
        key = order_key(e)
        if previous is not None and key < previous:
            raise ValueError("Event stream is out of order")
        previous = key
        datetime.fromisoformat(e["event_time"])
        if not e["event_time"].endswith("+00:00"):
            raise ValueError("Event times must be normalized UTC")
        if known_stations is not None and e["station_id"] not in known_stations:
            raise ValueError("Unknown station ID")
        kind = e["event_type"]
        counts[kind] += 1
        for value in e["payload"].values():
            if isinstance(value, (int, float)) and not math.isfinite(value):
                raise ValueError("Non-finite event payload")
        if kind == "price_update":
            if e["session_id"] is not None or e["connector_id"] is not None:
                raise ValueError("Prices are station-level events")
            p = Decimal(str(e["payload"]["price_per_kwh"]))
            if e["station_id"] in prices and prices[e["station_id"]] == p:
                raise ValueError("Unchanged price was repeated")
            if not p.is_finite() or p <= 0:
                raise ValueError("Invalid price")
            prices[e["station_id"]] = p
            continue
        key = (e["station_id"], e["connector_id"])
        sid = e["session_id"]
        if not sid or not isinstance(e["connector_id"], int) or e["connector_id"] < 1:
            raise ValueError(
                "Session event needs a session ID and positive connector ID"
            )
        if e["session_start_time"] > e["event_time"]:
            raise ValueError("Session event predates its start")
        if kind == "session_start":
            if key in active or sid in sessions:
                raise ValueError("Duplicate session or occupied connector")
            if e["session_start_time"] != e["event_time"]:
                raise ValueError("Incorrect start timestamp")
            active[key] = sid
            sessions[sid] = (key, e["session_start_time"])
        elif active.get(key) != sid:
            raise ValueError("Meter/end does not belong to an active connector session")
        elif sessions[sid][1] != e["session_start_time"]:
            raise ValueError("Inconsistent session start timestamp")
        elif kind == "session_end":
            if e["payload"]["energy_kwh"] + 0.011 < last_energy.get(sid, 0):
                raise ValueError("End energy is below the last meter reading")
            del active[key]
        else:
            if not 0 <= e["payload"]["soc_pct"] <= 100:
                raise ValueError("Invalid state of charge")
            energy = e["payload"]["energy_kwh"]
            if energy < last_energy.get(sid, 0):
                raise ValueError("Cumulative energy decreased")
            last_energy[sid] = energy
    if active:
        raise ValueError("Stream ends with incomplete sessions")
    return dict(
        events=len(ids),
        counts=dict(counts),
        sessions=len(sessions),
        station_ids_verified=known_stations is not None,
        ordering="passed",
        unique_event_ids="passed",
        session_lifecycle="passed",
        price_deduplication="passed",
    )
