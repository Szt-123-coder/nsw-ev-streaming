"""Real-broker publisher recovery tests; optional amqtt is needed for these tests."""

import importlib.util
import json
import select
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.publisher.publish import publish
from ev_stream.generation.common import read_events


def until(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("Timed out waiting for test condition")


class InterruptingProxy:
    """Drop a broker PUBACK after delivery, keeping the real subscriber online."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.stop = threading.Event()
        self.dropped = threading.Event()
        self.drop_ack = True
        self.block = False
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        while not self.stop.is_set():
            try:
                downstream, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            if self.block:
                downstream.close()
                continue
            threading.Thread(target=self.relay, args=(downstream,), daemon=True).start()

    def relay(self, downstream):
        with downstream, socket.create_connection(
            ("127.0.0.1", self.target_port)
        ) as upstream:
            while not self.stop.is_set():
                try:
                    readable, _, _ = select.select([downstream, upstream], [], [], 0.1)
                    for source in readable:
                        data = source.recv(65536)
                        if not data:
                            return
                        if source is upstream and self.drop_ack and data[0] >> 4 == 4:
                            self.drop_ack = False
                            self.dropped.set()
                            return
                        target = downstream if source is upstream else upstream
                        target.sendall(data)
                except OSError:
                    return

    def close(self):
        self.stop.set()
        self.listener.close()
        self.thread.join(timeout=2)


@unittest.skipUnless(
    importlib.util.find_spec("amqtt"),
    "Install requirements-local.txt for real MQTT tests",
)
class PublisherRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            cls.port = listener.getsockname()[1]
        cls.broker = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "tools/local_broker.py"),
                "--port",
                str(cls.port),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def ready():
            try:
                with socket.create_connection(("127.0.0.1", cls.port), timeout=0.2):
                    return True
            except OSError:
                return False

        try:
            until(ready)
        except BaseException:
            cls.broker.terminate()
            cls.broker.wait(timeout=5)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.broker.terminate()
        cls.broker.wait(timeout=5)

    def setUp(self):
        import paho.mqtt.client as mqtt

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.folder = Path(self.tmp.name)
        self.proxy = InterruptingProxy(self.port)
        self.addCleanup(self.proxy.close)
        self.topic = "test/recovery/" + self.folder.name
        self.received = []
        self.arrival_times = []
        self.subscribed = threading.Event()
        self.subscriber = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.subscriber.on_connect = lambda c, *args: c.subscribe(self.topic, qos=1)
        self.subscriber.on_subscribe = lambda *args: self.subscribed.set()

        def receive(client, userdata, message):
            self.arrival_times.append(time.monotonic())
            self.received.append(json.loads(message.payload))

        self.subscriber.on_message = receive
        self.subscriber.connect("127.0.0.1", self.port)
        self.subscriber.loop_start()
        self.addCleanup(self.close_subscriber)
        self.assertTrue(self.subscribed.wait(5))
        self.config = dict(
            host="127.0.0.1",
            port=self.proxy.port,
            topic=self.topic,
            qos=1,
            timeout_seconds=1,
            reconnect_timeout_seconds=8,
        )
        self.events = ROOT / "data/events/demo_events.jsonl"
        self.expected = list(read_events(self.events))
        self.logdir = self.folder / "publish"

    def close_subscriber(self):
        self.subscriber.disconnect()
        self.subscriber.loop_stop()

    def assert_complete(self):
        until(
            lambda: {e["event_id"] for e in self.received}
            == {e["event_id"] for e in self.expected}
        )
        # Redelivery is allowed, but first arrivals must retain the original order.
        first = list(dict.fromkeys(e["event_id"] for e in self.received))
        self.assertEqual(first, [e["event_id"] for e in self.expected])
        checkpoint = json.loads((self.logdir / "publish_checkpoint.json").read_text())
        self.assertEqual(checkpoint["next_index"], len(self.expected))

    def test_lost_puback_reconnects_and_replays_uncertain_event(self):
        result = publish(self.events, self.config, self.logdir, interval=0.1)
        self.assertTrue(self.proxy.dropped.is_set())
        self.assertGreaterEqual(result["reconnects"], 1)
        self.assertGreaterEqual(len(self.received), len(self.expected) + 1)
        self.assertTrue(
            all(
                b - a >= 0.09
                for a, b in zip(self.arrival_times, self.arrival_times[1:])
            )
        )
        self.assertGreaterEqual(result["minimum_send_gap_seconds"], 0.1)
        self.assert_complete()

    def test_timeout_preserves_cursor_and_explicit_resume_completes(self):
        self.proxy.block = True
        self.config["reconnect_timeout_seconds"] = 0.3
        with self.assertRaises(TimeoutError):
            publish(self.events, self.config, self.logdir, interval=0.1)
        self.assertEqual(
            json.loads((self.logdir / "publish_checkpoint.json").read_text())[
                "next_index"
            ],
            0,
        )
        with self.assertRaises(FileExistsError):
            publish(self.events, self.config, self.logdir)
        changed = dict(self.config, topic=self.topic + "/wrong")
        with self.assertRaises(ValueError):
            publish(self.events, changed, self.logdir, resume=True)
        self.proxy.block = False
        self.proxy.drop_ack = False
        self.config["reconnect_timeout_seconds"] = 8
        result = publish(
            self.events, self.config, self.logdir, interval=0.1, resume=True
        )
        self.assertTrue(result["all_events_acknowledged"])
        self.assert_complete()
        count = len(self.received)
        publish(self.events, self.config, self.logdir, interval=0.1, resume=True)
        self.assertEqual(len(self.received), count)

    def test_killed_process_resumes_without_resending_acknowledged_prefix(self):
        self.proxy.drop_ack = False
        config_path = self.folder / "mqtt.json"
        config_path.write_text(json.dumps(self.config))
        command = [
            sys.executable,
            str(ROOT / "run_generator.py"),
            "publish",
            "--events",
            str(self.events),
            "--config",
            str(config_path),
            "--logdir",
            str(self.logdir),
            "--interval",
            "0.5",
        ]
        process = subprocess.Popen(
            command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )

        def cursor():
            try:
                return json.loads(
                    (self.logdir / "publish_checkpoint.json").read_text()
                )["next_index"]
            except (FileNotFoundError, json.JSONDecodeError):
                return 0

        try:
            until(lambda: cursor() >= 2 or process.poll() is not None, timeout=20)
            if process.poll() is not None:
                self.fail(str(process.communicate()))
        finally:
            process.terminate()
            process.communicate(timeout=5)
        prefix = cursor()
        self.assertLess(prefix, len(self.expected))
        result = publish(
            self.events, self.config, self.logdir, interval=0.1, resume=True
        )
        self.assertEqual(result["resumed_from"], prefix)
        self.assert_complete()
        for event in self.expected[:prefix]:
            self.assertEqual(
                sum(e["event_id"] == event["event_id"] for e in self.received), 1
            )

    def test_invalid_timeouts_and_changed_stream_are_rejected(self):
        for timeout in [0, -1, float("nan")]:
            with self.assertRaises(ValueError):
                publish(
                    self.events,
                    dict(self.config, reconnect_timeout_seconds=timeout),
                    self.logdir,
                )
        self.proxy.drop_ack = False
        publish(self.events, self.config, self.logdir, interval=0.1)
        changed = self.folder / "events.jsonl"
        changed.write_bytes(self.events.read_bytes() + b"\n")
        with self.assertRaises(ValueError):
            publish(changed, self.config, self.logdir, resume=True)


if __name__ == "__main__":
    unittest.main()
