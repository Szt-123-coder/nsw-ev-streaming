"""Actual local MQTT round trip; exits after all demo events or a finite timeout."""

import argparse
import asyncio
import json
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from amqtt.broker import Broker
import paho.mqtt.client as mqtt
from local_broker import configuration
from ev_stream.generation.common import read_events, write_events, write_json
from ev_stream.publisher.publish import publish


def clients(port, events_path, output, interval):
    expected = list(read_events(events_path))
    received = []
    times = []
    ready = threading.Event()
    done = threading.Event()
    topic = "comp5339/assignment2/test/" + uuid.uuid4().hex
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2, client_id="a-test-sub-" + uuid.uuid4().hex[:8]
    )

    def on_connect(c, u, flags, reason, properties):
        if not reason.is_failure:
            c.subscribe(topic, qos=1)

    def on_subscribe(c, u, mid, reasons, properties):
        ready.set()

    def on_message(c, u, msg):
        received.append(json.loads(msg.payload))
        times.append(time.monotonic())
        if len(received) >= len(expected):
            done.set()

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.connect("127.0.0.1", port)
    client.loop_start()
    try:
        if not ready.wait(5):
            raise TimeoutError("Subscriber did not receive SUBACK")
        summary = publish(
            events_path,
            {"host": "127.0.0.1", "port": port, "topic": topic, "qos": 1},
            output / "publisher",
            interval,
        )
        if not done.wait(5):
            raise TimeoutError("Not all messages received")
        if received != expected:
            raise AssertionError("Received payload/order differs from source stream")
        write_events(output / "received_events.jsonl", received)
        gaps = [b - a for a, b in zip(times, times[1:])]
        result = dict(
            status="passed",
            transport="real loopback TCP/MQTT 3.1.1; aMQTT broker; paho clients",
            messages_received=len(received),
            all_payloads_and_order_equal=True,
            all_four_types_received=len({e["event_type"] for e in received}) == 4,
            minimum_publisher_gap_seconds=summary["minimum_send_gap_seconds"],
            minimum_observed_receiver_gap_seconds=min(gaps) if gaps else None,
            full_dataset_mqtt_replayed=False,
        )
        write_json(output / "roundtrip_summary.json", result)
        return result
    finally:
        client.disconnect()
        client.loop_stop()


async def run(path, output, interval):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    broker = Broker(configuration(port))
    await broker.start()
    try:
        return await asyncio.to_thread(clients, port, path, output, interval)
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument(
        "--events", type=Path, default=ROOT / "data/events/demo_events.jsonl"
    )
    p.add_argument("--output", type=Path, default=ROOT / "validation/mqtt_roundtrip")
    p.add_argument("--interval", type=float, default=0.11)
    a = p.parse_args()
    print(json.dumps(asyncio.run(run(a.events, a.output, a.interval)), indent=2))
