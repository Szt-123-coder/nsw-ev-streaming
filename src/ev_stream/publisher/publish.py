"""Ordered, acknowledged MQTT replay with a measured minimum send interval."""

import csv
import json
import math
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from ev_stream.generation.common import read_events, write_json, digest
from ev_stream.generation.events import validate


def replay(events, send, interval=0.11, clock=time.monotonic, sleep=time.sleep):
    """Pace publish calls using a monotonic clock, even when the clock wakes early."""
    if not math.isfinite(interval) or interval < 0.1:
        raise ValueError("Publish interval must be at least 0.1 seconds")
    previous = None
    for e in events:
        if previous is not None:
            while True:
                remaining = interval - (clock() - previous)
                if remaining <= 0:
                    break
                sleep(max(remaining, 0.000001))
        now = clock()
        gap = None if previous is None else now - previous
        send(e, now, gap)
        previous = now


def _save_checkpoint(path, checkpoint):
    """Replace the cursor atomically, only after the corresponding PUBACK."""
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as output:
        json.dump(checkpoint, output, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    # Windows readers may briefly hold a handle that prevents replacement.
    deadline = time.monotonic() + 1
    while True:
        try:
            os.replace(temporary, path)
            break
        except PermissionError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


def publish(path, config, logdir, interval=0.11, *, resume=False):
    """Publish in order; reconnect in-process and resume from a durable cursor.

    QoS 1 may redeliver an uncertain event after a crash. The subscriber must
    retain its database and deduplicate by event_id when resuming this run.
    """
    import paho.mqtt.client as mqtt

    if not math.isfinite(interval) or interval < 0.1:
        raise ValueError("Publish interval must be at least 0.1 seconds")
    timeout = float(config.get("timeout_seconds", 10))
    recovery_timeout = float(config.get("reconnect_timeout_seconds", 60))
    if any(
        not math.isfinite(value) or value <= 0 for value in (timeout, recovery_timeout)
    ):
        raise ValueError(
            "Connection and reconnect timeouts must be positive and finite"
        )
    events = list(read_events(path))
    if not events:
        raise ValueError("Empty event stream")
    validate(events)
    topic = config["topic"]
    if not topic or "+" in topic or "#" in topic:
        raise ValueError("Publishing topic must be a literal topic without wildcards")
    if int(config.get("qos", 1)) != 1:
        raise ValueError("This publisher requires QoS 1")
    host = config.get("host", "127.0.0.1")
    port = int(config.get("port", 1883))
    identity = dict(
        event_file_sha256=digest(path),
        broker=host,
        port=port,
        topic=topic,
        tls=bool(config.get("tls", False)),
        qos=1,
    )
    logdir = Path(logdir)
    checkpoint_path = logdir / "publish_checkpoint.json"
    if resume:
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        if checkpoint.get("identity") != identity:
            raise ValueError(
                "Resume requires the same event file and broker/topic settings"
            )
        cursor = checkpoint.get("next_index")
        if type(cursor) is not int or not 0 <= cursor <= len(events):
            raise ValueError("Invalid checkpoint cursor")
        previous_id = events[cursor - 1]["event_id"] if cursor else None
        if checkpoint.get("last_event_id") != previous_id:
            raise ValueError("Checkpoint does not match the acknowledged event prefix")
    else:
        logdir.mkdir(parents=True, exist_ok=False)
        checkpoint = dict(
            identity=identity,
            next_index=0,
            last_event_id=None,
            client_id="publisher-" + uuid.uuid4().hex[:16],
        )
        cursor = 0
        _save_checkpoint(checkpoint_path, checkpoint)

    summary = dict(
        status="failed",
        published_acknowledged=cursor,
        resumed_from=cursor,
        reconnects=0,
        **identity,
        retain=False,
        interval_seconds=interval,
        started_at_utc=datetime.now(timezone.utc).isoformat(),
    )
    condition = threading.Condition()
    connected = False
    connections = 0
    errors = []
    acknowledged = set()
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=checkpoint["client_id"],
        protocol=mqtt.MQTTv311,
        clean_session=True,
        reconnect_on_failure=True,
    )
    client.reconnect_delay_set(min_delay=1, max_delay=8)
    client.max_inflight_messages_set(1)
    client.max_queued_messages_set(1)
    client.connect_timeout = timeout

    def on_connect(client, userdata, flags, reason, properties):
        nonlocal connected, connections
        with condition:
            if reason.is_failure:
                errors.append("Broker refused connection: " + str(reason))
            else:
                connected = True
                connections += 1
                summary["reconnects"] = max(0, connections - 1)
            condition.notify_all()

    def on_disconnect(client, userdata, flags, reason, properties):
        nonlocal connected
        with condition:
            connected = False
            condition.notify_all()

    def on_publish(client, userdata, mid, reason, properties):
        with condition:
            if reason.is_failure:
                errors.append("Broker rejected publication: " + str(reason))
            else:
                acknowledged.add(mid)
            condition.notify_all()

    def wait_until(predicate, deadline):
        with condition:
            while True:
                if errors:
                    raise ConnectionError(errors[0])
                if predicate():
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        "MQTT recovery deadline exceeded; use --resume with the same logdir"
                    )
                condition.wait(min(remaining, 0.25))

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish = on_publish
    if identity["tls"]:
        client.tls_set()
    username = os.environ.get("MQTT_USERNAME")
    if username:
        client.username_pw_set(username, os.environ.get("MQTT_PASSWORD"))
    gaps = []
    previous_send = None
    last_acknowledged_at = None
    try:
        if cursor == len(events):
            summary.update(
                status="passed",
                all_events_acknowledged=True,
                minimum_send_gap_seconds=None,
            )
            return summary
        client.connect_async(host, port, 60)
        client.loop_start()
        log_path = logdir / "publish_log.csv"
        needs_header = not log_path.exists() or log_path.stat().st_size == 0
        with log_path.open("a", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(
                output,
                fieldnames=[
                    "sequence",
                    "event_id",
                    "event_type",
                    "event_time",
                    "sent_at_utc",
                    "monotonic_seconds",
                    "gap_seconds",
                    "mqtt_mid",
                    "acknowledged",
                ],
            )
            if needs_header:
                writer.writeheader()
            # A restarted process has no usable monotonic timestamp from its predecessor.
            if resume:
                time.sleep(interval)
            for index in range(cursor, len(events)):
                deadline = time.monotonic() + recovery_timeout
                wait_until(lambda: connected, deadline)
                if last_acknowledged_at is not None:
                    while time.monotonic() - last_acknowledged_at < interval:
                        time.sleep(
                            max(
                                0.000001,
                                interval - (time.monotonic() - last_acknowledged_at),
                            )
                        )
                wait_until(lambda: connected, deadline)
                event = events[index]
                sent_at = datetime.now(timezone.utc).isoformat()
                sent = time.monotonic()
                gap = sent - previous_send if previous_send is not None else None
                info = client.publish(
                    topic,
                    json.dumps(
                        event,
                        ensure_ascii=False,
                        separators=(",", ":"),
                        allow_nan=False,
                    ),
                    qos=1,
                    retain=False,
                )
                # With QoS 1, Paho queues NO_CONN messages and resends them on reconnect.
                # Keep the same pending message; do not enqueue another copy on timeout.
                if info.rc not in (mqtt.MQTT_ERR_SUCCESS, mqtt.MQTT_ERR_NO_CONN):
                    raise ConnectionError(f"publish rc={info.rc}")
                wait_until(lambda: info.mid in acknowledged, deadline)
                last_acknowledged_at = time.monotonic()
                with condition:
                    acknowledged.discard(info.mid)
                writer.writerow(
                    dict(
                        sequence=event["sequence"],
                        event_id=event["event_id"],
                        event_type=event["event_type"],
                        event_time=event["event_time"],
                        sent_at_utc=sent_at,
                        monotonic_seconds=sent,
                        gap_seconds=gap,
                        mqtt_mid=info.mid,
                        acknowledged=True,
                    )
                )
                output.flush()
                os.fsync(output.fileno())
                checkpoint.update(next_index=index + 1, last_event_id=event["event_id"])
                _save_checkpoint(checkpoint_path, checkpoint)
                summary["published_acknowledged"] = index + 1
                previous_send = sent
                if gap is not None:
                    gaps.append(gap)
        summary.update(
            status="passed",
            all_events_acknowledged=True,
            minimum_send_gap_seconds=min(gaps) if gaps else None,
        )
        return summary
    except BaseException as error:
        summary["error"] = str(error) or type(error).__name__
        raise
    finally:
        client.disconnect()
        client.loop_stop()
        summary["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        write_json(logdir / "publish_summary.json", summary)
