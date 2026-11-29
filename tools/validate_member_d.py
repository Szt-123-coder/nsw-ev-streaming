"""Real MQTT -> C -> D acceptance diagnostic, optionally serving the actual UI.

Stores the actual received database and published JSON sequence. Never resets an
existing DB or overwrites a previous evidence directory. This does not claim B
application integration. Use --start-delay/--interval/--linger for visual QA.
"""

import argparse
import asyncio
import hashlib
import json
import logging
import socket
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from amqtt.broker import Broker
from werkzeug.serving import make_server
from local_broker import configuration
from ev_stream.generation.common import read_events
from ev_stream.publisher.publish import publish
from ev_stream.storage import EventStore
from ev_stream.dashboard.app import create_app
from ev_stream.dashboard.demo_transport import DemoMqttAdapter
from ev_stream.dashboard.model import DashboardModel, station_status


def dump(path, value):
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )


async def run(args):
    if args.output.exists() or args.db.exists():
        raise FileExistsError(
            "Use new --output and --db paths; previous evidence is never overwritten."
        )
    args.output.mkdir(parents=True)
    expected = list(read_events(ROOT / "data/events/demo_events.jsonl"))
    dump(args.output / "published_events.json", expected)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    broker = Broker(configuration(port))
    await broker.start()
    store = EventStore(args.db)
    observed = []
    finished = threading.Event()
    retained = {}
    session = None
    model = None

    def delivered(result):
        nonlocal retained, session
        view = model.snapshot(expected[0]["station_id"], session, retained)
        retained, session = view["retained"], view["session"]
        row = dict(
            status=result["status"],
            metrics=view["metrics"],
            curve_points=len(view["curve"]),
            state=station_status(view["selected"]),
            event_time=view["transport"].get("event_time"),
        )
        observed.append(row)
        dump(args.output / "progress.json", dict(deliveries=len(observed), latest=row))
        if len(observed) == len(expected):
            finished.set()

    bridge = DemoMqttAdapter(
        store,
        dict(
            host="127.0.0.1",
            port=port,
            qos=1,
            topic="comp5339/assignment2/member-d/diagnostic",
        ),
        on_delivery=delivered,
    )
    model = DashboardModel(store, mode="live", status_provider=bridge.status.snapshot)
    http, http_thread = None, None
    try:
        bridge.start()
        if not await asyncio.to_thread(bridge.ready.wait, 10):
            raise TimeoutError("Diagnostic subscriber did not receive SUBACK")
        if args.web_port:
            app = create_app(store, mode="live", status_provider=bridge.status.snapshot)
            http = make_server("127.0.0.1", args.web_port, app.server, threaded=True)
            http_thread = threading.Thread(target=http.serve_forever, daemon=True)
            http_thread.start()
            print(
                f"DASHBOARD http://127.0.0.1:{args.web_port} | publication starts in {args.start_delay}s",
                flush=True,
            )
        await asyncio.sleep(args.start_delay)
        publication = await asyncio.to_thread(
            publish,
            ROOT / "data/events/demo_events.jsonl",
            dict(host="127.0.0.1", port=port, qos=1, topic=bridge.config["topic"]),
            args.output / "publisher",
            args.interval,
        )
        if not await asyncio.to_thread(finished.wait, 10):
            raise TimeoutError("Not all sample messages were committed")
        assert [r["metrics"]["active_sessions"] for r in observed] == [
            0,
            1,
            1,
            1,
            1,
            0,
            0,
        ]
        assert [r["curve_points"] for r in observed] == [0, 0, 1, 2, 3, 3, 3]
        assert [r["state"] for r in observed] == [
            "idle",
            "active",
            "active",
            "active",
            "active",
            "idle",
            "idle",
        ]
        metrics = store.metrics()
        assert metrics["stored_events"] == 7 and metrics["completed_sessions"] == 1
        assert str(metrics["total_energy_kwh"]) == "35.740000"
        with store._lock:
            received = [
                json.loads(r[0])
                for r in store.con.execute(
                    "SELECT raw_event FROM a2.events ORDER BY sequence"
                ).fetchall()
            ]
        assert received == expected
        result = dict(
            status="passed",
            method="real loopback MQTT -> C EventStore -> D model and Dash server",
            b_application_integrated=False,
            expected_events=7,
            full_stream_replayed=False,
            all_payloads_equal=True,
            observations=observed,
            final_metrics=metrics,
            minimum_publish_gap=publication["minimum_send_gap_seconds"],
            ui_browser_verified=False,
            note="Browser checks and screenshots are recorded separately when performed.",
        )
        dump(args.output / "summary.json", result)
        print(json.dumps(result, default=str, indent=2), flush=True)
        if args.linger:
            print(
                f"Keeping dashboard available for {args.linger}s for visual QA.",
                flush=True,
            )
            await asyncio.sleep(args.linger)
    finally:
        if http:
            await asyncio.to_thread(http.shutdown)
            http.server_close()
            http_thread.join(timeout=5)
        bridge.stop()
        store.close()
        await broker.shutdown()
        if args.db.exists():
            dump(
                args.output / "database_manifest.json",
                dict(
                    database=str(args.db),
                    sha256=hashlib.sha256(args.db.read_bytes()).hexdigest(),
                    source="actual seven-message MQTT diagnostic",
                    completed_at_utc=datetime.now(timezone.utc).isoformat(),
                ),
            )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--db", type=Path, required=True)
    p.add_argument("--web-port", type=int, default=0)
    p.add_argument("--interval", type=float, default=0.2)
    p.add_argument("--start-delay", type=float, default=0)
    p.add_argument("--linger", type=float, default=0)
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(run(p.parse_args()))
