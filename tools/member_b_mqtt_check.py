"""Real A publisher -> B subscriber -> C store; retain a fresh run DB and evidence.
"""

import argparse
import asyncio
import json
import logging
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from amqtt.broker import Broker
from local_broker import configuration
from ev_stream.generation.common import read_events
from ev_stream.publisher.publish import publish
from ev_stream.storage import EventStore
from ev_stream.subscriber import SubscriberRuntime, json_value


def clients(port, output):
    expected = list(read_events(ROOT / "data/events/demo_events.jsonl"))
    config = dict(
        host="127.0.0.1",
        port=port,
        topic="comp5339/assignment2/b-check/" + uuid.uuid4().hex,
        qos=1,
        timeout_seconds=10,
    )
    observed = []
    with EventStore(output / "subscriber.duckdb") as store:
        runtime = SubscriberRuntime(
            store, config, client_id="b-check-" + uuid.uuid4().hex
        )
        process = runtime.process

        def capture(payload, *, source="mqtt"):
            result = process(payload, source=source)
            observed.append(dict(result=result, snapshot=runtime.snapshot()))
            return result

        runtime.process = capture
        try:
            runtime.start()
            publication = publish(
                ROOT / "data/events/demo_events.jsonl",
                config,
                output / "publisher",
                0.3,
            )
            runtime.client.publish(
                config["topic"], json.dumps(dict(expected[0], sequence=999)), qos=1
            ).wait_for_publish(5)
            runtime.client.publish(
                config["topic"], "{invalid-json", qos=1
            ).wait_for_publish(5)
            deadline = time.monotonic() + 10
            while (
                len(observed) < 9
                and not runtime.failed.is_set()
                and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            assert not runtime.failed.is_set(), runtime.error
            assert [o["result"]["status"] for o in observed] == ["accepted"] * 7 + [
                "duplicate",
                "rejected",
            ]
            counts = [o["snapshot"]["metrics"]["active_sessions"] for o in observed[:7]]
            assert counts == [0, 1, 1, 1, 1, 0, 0], counts
            assert (
                len(observed[4]["snapshot"]["curves"][expected[1]["session_id"]]) == 3
            )
            assert store.metrics()["completed_sessions"] == 1
            assert str(store.metrics()["total_energy_kwh"]) == "35.740000"
            actual = [
                json.loads(r[0])
                for r in store.con.execute(
                    "SELECT raw_event FROM a2.events ORDER BY sequence"
                ).fetchall()
            ]
            assert actual == expected
        finally:
            runtime.stop()
        summary = dict(
            status="passed",
            transport="real loopback MQTT 3.1.1, A publisher -> B runtime -> C store",
            database=str((output / "subscriber.duckdb").resolve()),
            received_deliveries=len(observed),
            active_counts=counts,
            health=runtime.health(),
            metrics=store.metrics(),
            checks=store.checks(),
            payloads_equal=True,
            minimum_send_gap_seconds=publication["minimum_send_gap_seconds"],
            dashboard_tested=False,
            full_stream_replayed=False,
        )
        (output / "observations.json").write_text(
            json.dumps(json_value(observed), indent=2) + "\n", encoding="utf-8"
        )
        # The actual seven business events published by A, plus two diagnostic deliveries.
        (output / "published_events.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in expected), encoding="utf-8"
        )
        (output / "diagnostic_deliveries.jsonl").write_text(
            json.dumps(dict(expected[0], sequence=999)) + "\n{invalid-json\n",
            encoding="utf-8",
        )
    # Reopen the actual subscriber database to verify state survived shutdown.
    with EventStore(output / "subscriber.duckdb") as reopened:
        assert reopened.metrics()["stored_events"] == 7
    (output / "summary.json").write_text(
        json.dumps(json_value(summary), indent=2) + "\n", encoding="utf-8"
    )
    return summary


async def run(output):
    output.mkdir(parents=True, exist_ok=False)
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=ROOT / "validation/member_b_mqtt"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    print(json.dumps(json_value(asyncio.run(run(args.output))), indent=2))
