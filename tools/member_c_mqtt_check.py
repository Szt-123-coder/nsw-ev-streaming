"""Finite real MQTT -> C storage diagnostic; not Member B's application subscriber."""

import argparse
import asyncio
import json
import socket
import sys
import tempfile
import threading
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from amqtt.broker import Broker
import paho.mqtt.client as mqtt
from local_broker import configuration
from ev_stream.generation.common import read_events
from ev_stream.publisher.publish import publish
from ev_stream.storage import EventStore


def clients(port, output):
    expected = list(read_events(ROOT / "data/events/demo_events.jsonl"))
    topic = "comp5339/assignment2/c-test/" + uuid.uuid4().hex
    ready, done = threading.Event(), threading.Event()
    observed, failures = [], []
    with tempfile.TemporaryDirectory() as temporary, EventStore(
        Path(temporary) / "mqtt.duckdb"
    ) as store:
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="c-check-" + uuid.uuid4().hex[:8],
        )

        def connected(c, u, flags, reason, properties):
            if not reason.is_failure:
                c.subscribe(topic, qos=1)

        def subscribed(c, u, mid, reasons, properties):
            if any(r.is_failure for r in reasons):
                failures.append("SUBACK failure")
            ready.set()

        def received(c, u, message):
            try:
                result = store.ingest(message.payload, source="mqtt-loopback")
                observed.append(dict(result, metrics=store.metrics()))
                if len(observed) == len(expected) + 2:
                    done.set()
            except Exception as exc:
                failures.append(repr(exc))
                done.set()

        client.on_connect, client.on_subscribe, client.on_message = (
            connected,
            subscribed,
            received,
        )
        client.connect("127.0.0.1", port)
        client.loop_start()
        try:
            if not ready.wait(5) or failures:
                raise RuntimeError("MQTT subscription failed: " + str(failures))
            publisher = publish(
                ROOT / "data/events/demo_events.jsonl",
                dict(host="127.0.0.1", port=port, topic=topic, qos=1),
                output / "publisher",
                0.11,
            )
            client.publish(
                topic, json.dumps(dict(expected[0], sequence=999)), qos=1
            ).wait_for_publish(5)
            client.publish(topic, "{invalid-json", qos=1).wait_for_publish(5)
            if not done.wait(10) or failures:
                raise RuntimeError("MQTT storage failed: " + str(failures))
            assert [r["status"] for r in observed] == ["accepted"] * 7 + [
                "duplicate",
                "rejected",
            ]
            assert observed[1]["metrics"]["active_sessions"] == 1
            assert observed[4]["metrics"]["active_sessions"] == 1
            assert observed[5]["metrics"]["active_sessions"] == 0
            assert store.metrics()["completed_sessions"] == 1
            assert str(store.metrics()["total_energy_kwh"]) == "35.740000"
            actual = [
                json.loads(r[0])
                for r in store.con.execute(
                    "SELECT raw_event FROM a2.events ORDER BY sequence"
                ).fetchall()
            ]
            assert actual == expected
            result = dict(
                status="passed",
                transport="loopback TCP/MQTT 3.1.1 -> EventStore.ingest",
                received_deliveries=len(observed),
                unique_events=7,
                duplicate_receipts=1,
                rejected_receipts=1,
                payloads_equal=True,
                live_active_counts=[r["metrics"]["active_sessions"] for r in observed],
                final_metrics=store.metrics(),
                checks=store.checks(),
                minimum_publisher_gap_seconds=publisher["minimum_send_gap_seconds"],
                full_dataset_mqtt_replayed=False,
                member_b_application_tested=False,
            )
        finally:
            client.disconnect()
            client.loop_stop()
    output.mkdir(parents=True, exist_ok=True)
    (output / "summary.json").write_text(
        json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8"
    )
    return result


async def run(output):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    broker = Broker(configuration(port))
    await broker.start()
    try:
        return await asyncio.to_thread(clients, port, output)
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=ROOT / "validation/member_c_mqtt")
    args = p.parse_args()
    print(json.dumps(asyncio.run(run(args.output)), indent=2, default=str))
