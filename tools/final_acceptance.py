"""Bounded acceptance using actual generated events, A publishing and B/C/D.

AI-assisted validation tool; this is not a second application implementation.
Only fresh run paths are accepted. Source events and source databases are unchanged.
"""

import argparse
import asyncio
from collections import Counter, defaultdict
from decimal import Decimal
import json
import logging
from pathlib import Path
import socket
import sys
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from amqtt.broker import Broker
from local_broker import configuration
from ev_stream.generation.common import digest, read_events, write_events, write_json
from ev_stream.generation.events import sequence, validate
from ev_stream.publisher.publish import publish
from ev_stream.storage import EventStore
from ev_stream.subscriber import SubscriberRuntime, json_value
from ev_stream.dashboard.app import create_app
from ev_stream.dashboard.model import health_to_status
from werkzeug.serving import make_server


def prepare():
    source = list(read_events(ROOT / "data/events/events.jsonl.gz"))
    groups = defaultdict(list)
    prices = defaultdict(list)
    for e in source:
        (
            groups[e["session_id"]] if e["session_id"] else prices[e["station_id"]]
        ).append(e)
    candidates = []
    for sid, rows in groups.items():
        start = next((e for e in rows if e["event_type"] == "session_start"), None)
        end = next((e for e in rows if e["event_type"] == "session_end"), None)
        meters = sum(e["event_type"] == "meter" for e in rows)
        if start and end and 3 <= meters <= 8:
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
        raise ValueError("No bounded overlapping-connector example found in source")
    other = min(
        (c for c in candidates if c[2] != pair[0][2]),
        key=lambda c: (
            abs(
                __import__("datetime").datetime.fromisoformat(c[0]).timestamp()
                - __import__("datetime").datetime.fromisoformat(pair[0][0]).timestamp()
            ),
            c,
        ),
    )
    chosen_sessions = [c[4] for c in (*pair, other)]
    chosen = [e for sid in chosen_sessions for e in groups[sid]]
    for station in sorted({e["station_id"] for e in chosen}):
        rows = [e for e in chosen if e["station_id"] == station]
        lo, hi = min(e["event_time"] for e in rows), max(e["event_time"] for e in rows)
        before = [e for e in prices[station] if e["event_time"] <= lo]
        during = [e for e in prices[station] if lo < e["event_time"] <= hi]
        after = [e for e in prices[station] if e["event_time"] > hi]
        chosen.extend(before[-1:] + during + after[:1])
    events = sequence(chosen)
    validation = validate(events, {e["station_id"] for e in source})
    path = ROOT / "data/events/acceptance_events.jsonl"
    if path.exists():
        existing = list(read_events(path))
        if existing != events:
            raise FileExistsError(
                "Acceptance input differs; no existing input overwritten"
            )
    else:
        write_events(path, events)
    manifest = dict(
        source="data/events/events.jsonl.gz",
        source_sha256=digest(ROOT / "data/events/events.jsonl.gz"),
        event_file="data/events/acceptance_events.jsonl",
        event_file_sha256=digest(path),
        selection="three complete original sessions: overlapping connectors at one station plus another station; initial and changed prices",
        session_ids=chosen_sessions,
        station_ids=sorted({e["station_id"] for e in events}),
        payloads_and_event_ids_unchanged=True,
        sequence_renumbered=True,
        validation=validation,
        expected_energy_kwh=str(
            sum(
                (
                    Decimal(str(e["payload"]["energy_kwh"]))
                    for e in events
                    if e["event_type"] == "session_end"
                ),
                Decimal(0),
            )
        ),
        expected_cost_aud=str(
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
    write_json(ROOT / "data/events/acceptance_manifest.json", manifest)
    return manifest


def http_update(app, selected=None, session=None, retained=None, cache=None):
    """Check Dash's actual HTTP wildcard-output protocol against rendered layout."""
    client = app.server.test_client()
    layout = client.get("/_dash-layout")
    assert layout.status_code == 200
    ids = []

    def visit(node):
        if isinstance(node, dict):
            component = node.get("props", {}).get("id")
            if (
                isinstance(component, dict)
                and component.get("type") == "station-marker"
            ):
                ids.append(component["station_id"])
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for value in node:
                visit(value)

    # App layout is the original empty live layout, while callbacks may have added
    # marker children in browsers; pass the currently committed marker order.
    ids = [
        r["station_id"]
        for r in app.dashboard_model.store.station_state()
        if r.get("price_time") is not None
        or r["active_sessions"]
        or r["completed_sessions"]
    ]
    key = next(k for k in app.callback_map if "metric-active" in k)
    outputs = []
    for output in app.callback_map[key]["output"]:
        if isinstance(output.component_id, dict):
            outputs.append(
                [
                    dict(
                        id={"type": output.component_id["type"], "station_id": sid},
                        property=output.component_property,
                    )
                    for sid in ids
                ]
            )
        else:
            outputs.append(
                dict(id=output.component_id, property=output.component_property)
            )
    request = dict(
        output=key,
        outputs=outputs,
        changedPropIds=["refresh-clock.n_intervals"],
        inputs=[
            dict(id="refresh-clock", property="n_intervals", value=1),
            dict(id="selected-station", property="data", value=selected),
            dict(id="session-select", property="value", value=session),
        ],
        state=[
            dict(id="retained-session", property="data", value=retained or {}),
            dict(id="render-cache", property="data", value=cache),
            dict(id="visible-ids", property="data", value=ids),
        ],
    )
    response = client.post("/_dash-update-component", json=request)
    assert response.status_code in (200, 204), response.get_data(as_text=True)
    return response.status_code, (
        response.get_json() if response.status_code == 200 else None
    )


def clients(
    port,
    output,
    db,
    web_port,
    interval,
    linger,
    start_delay,
    event_file=None,
    min_stations=2,
):
    event_file = ROOT / (event_file or "data/events/acceptance_events.jsonl")
    events = list(read_events(event_file))
    config = dict(
        host="127.0.0.1",
        port=port,
        topic="comp5339/assignment2/acceptance/" + uuid.uuid4().hex,
        qos=1,
        timeout_seconds=15,
    )
    write_json(output / "mqtt_config.json", config)
    observed = []
    failures = []
    active = set()
    completed = set()
    expected_energy = Decimal(0)
    max_same_station = 0
    completed_curves_checked = set()
    server = None
    with EventStore(db) as store:
        runtime = SubscriberRuntime(
            store, config, client_id="acceptance-" + uuid.uuid4().hex
        )
        app = create_app(
            store,
            mode="live",
            status_provider=lambda: health_to_status(runtime.health()),
        )
        process = runtime.process

        def capture(payload, *, source="mqtt"):
            nonlocal expected_energy, max_same_station
            result = process(payload, source=source)
            e = json.loads(payload)
            try:
                assert result["status"] == "accepted", result
                if e["event_type"] == "session_start":
                    active.add(e["session_id"])
                if e["event_type"] == "session_end":
                    active.remove(e["session_id"])
                    completed.add(e["session_id"])
                    expected_energy += Decimal(str(e["payload"]["energy_kwh"]))
                snapshot = runtime.snapshot(include_unseen=False)
                metrics = store.metrics()
                assert metrics["active_sessions"] == len(active)
                assert metrics["completed_sessions"] == len(completed)
                assert metrics["total_energy_kwh"] == expected_energy
                rows = store.active_sessions()
                max_same_station = max(
                    max_same_station,
                    max(Counter(r["station_id"] for r in rows).values(), default=0),
                )
                # Verify each selected completed curve at its own end event;
                # do not repeatedly query every old session on every delivery.
                for sid in (
                    [e["session_id"]] if e["event_type"] == "session_end" else []
                ):
                    points = store.session_curve(sid)
                    if points:
                        code, body = http_update(
                            app,
                            e["station_id"],
                            sid,
                            dict(
                                station_id=e["station_id"],
                                session_id=sid,
                                label="Connector · Active",
                            ),
                        )
                        assert code == 200
                        if sid == e["session_id"]:
                            assert (
                                body["response"]["session-state"]["children"]
                                == "Completed"
                            )
                            assert len(
                                body["response"]["energy-curve"]["figure"]["data"][0][
                                    "y"
                                ]
                            ) == len(points)
                            completed_curves_checked.add(sid)
                observed.append(
                    dict(
                        sequence=e["sequence"],
                        event_id=e["event_id"],
                        event_type=e["event_type"],
                        snapshot=snapshot,
                        http_status=http_update(app, e["station_id"])[0],
                    )
                )
            except Exception as exc:
                failures.append(repr(exc))
                raise
            return result

        runtime.process = capture
        try:
            runtime.start()
            if web_port:
                server = make_server("127.0.0.1", web_port, app.server, threaded=True)
                threading.Thread(target=server.serve_forever, daemon=True).start()
            endpoint = (
                f"http://127.0.0.1:{web_port}" if web_port else "headless HTTP checks"
            )
            print(
                f"Acceptance ready; {endpoint}; events={len(events)}; publication starts in {start_delay}s",
                flush=True,
            )
            time.sleep(start_delay)
            published = publish(event_file, config, output / "publisher", interval)
            deadline = time.monotonic() + 30
            while (
                len(observed) < len(events)
                and not runtime.failed.is_set()
                and time.monotonic() < deadline
            ):
                time.sleep(0.03)
            assert not failures, failures
            assert not runtime.failed.is_set(), runtime.error
            assert len(observed) == len(events), (len(observed), len(events))
            assert max_same_station >= 2
            assert len({e["station_id"] for e in events}) >= min_stations
            assert completed_curves_checked == completed
            actual = {
                k: json.loads(v)
                for k, v in store.con.execute(
                    "select event_id,raw_event::varchar from a2.events"
                ).fetchall()
            }
            assert actual == {e["event_id"]: e for e in events}
            summary = dict(
                status="passed",
                transport="real local MQTT: A publisher -> actual B SubscriberRuntime -> C EventStore -> D Dash HTTP callbacks",
                database=str(db.relative_to(ROOT)),
                published_events=len(events),
                station_count=len({e["station_id"] for e in events}),
                session_count=len(completed),
                max_simultaneous_same_station=max_same_station,
                completed_curves_checked=len(completed_curves_checked),
                metrics=store.metrics(),
                checks=store.checks(),
                payloads_equal=True,
                health=runtime.health(),
                publisher=published,
                dashboard_http_tested=True,
                browser_visual_tested=False,
                full_stream_replayed=False,
            )
            write_json(output / "observations.json", json_value(observed))
            write_json(output / "summary.json", json_value(summary))
            write_json(
                output / "final_snapshot.json", runtime.snapshot(include_unseen=False)
            )
            write_json(output / "published_events.json", events)
            print(
                "ACCEPTANCE PASSED"
                + (
                    "; UI remains available for visual inspection."
                    if server
                    else " (headless HTTP checks)."
                ),
                flush=True,
            )
            time.sleep(linger)
        finally:
            runtime.stop()
            if server:
                server.shutdown()
    with EventStore(db) as reopened:
        assert reopened.metrics()["stored_events"] == len(events)
    return summary


async def run(args):
    output = ROOT / args.output
    db = ROOT / args.db
    if output.exists() or db.exists():
        raise FileExistsError("Choose new output and database paths; nothing was reset")
    output.mkdir(parents=True)
    db.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.WARNING,
        handlers=[logging.FileHandler(output / "runtime.log", encoding="utf-8")],
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    broker = Broker(configuration(port))
    await broker.start()
    try:
        return await asyncio.to_thread(
            clients,
            port,
            output,
            db,
            args.web_port,
            args.interval,
            args.linger,
            args.start_delay,
            args.events,
            args.min_stations,
        )
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare-only", action="store_true")
    parser.add_argument("--output", default="validation/final_acceptance")
    parser.add_argument("--db", default="database/live_acceptance.duckdb")
    parser.add_argument("--web-port", type=int, default=0)
    parser.add_argument("--interval", type=float, default=0.3)
    parser.add_argument("--linger", type=float, default=0)
    parser.add_argument("--start-delay", type=float, default=0)
    parser.add_argument(
        "--events",
        type=Path,
        help="Use an existing complete-session event file; do not regenerate the 30-event fixture",
    )
    parser.add_argument("--min-stations", type=int, default=2)
    args = parser.parse_args()
    if args.events:
        metadata = {
            row["station_id"]
            for row in __import__("csv").DictReader(
                (ROOT / "data/prepared/station_metadata.csv").open(encoding="utf-8-sig")
            )
        }
        print(json.dumps(validate(read_events(ROOT / args.events), metadata), indent=2))
    else:
        print(json.dumps(prepare(), indent=2))
    if not args.prepare_only:
        print(json.dumps(json_value(asyncio.run(run(args))), indent=2))
