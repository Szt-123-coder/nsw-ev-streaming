"""B integration tests using C's real store and A's schema-v1 fixtures.
"""
import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from ev_stream.generation.common import read_events, event_id
from ev_stream.storage import EventStore
from ev_stream.subscriber import SubscriberRuntime, load_config


class SubscriberTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.events = list(read_events(ROOT / 'data/events/demo_events.jsonl'))
        cls.config = load_config(ROOT / 'config/mqtt.example.json')

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.path = Path(self.temporary.name) / 'test.duckdb'
        self.store = EventStore(self.path)
        self.runtime = SubscriberRuntime(self.store, self.config, retry_delay=0)

    def tearDown(self):
        self.runtime.stop()
        self.store.close()
        self.temporary.cleanup()

    def test_lifecycle_and_json_snapshot(self):
        snapshots = []
        for event in self.events:
            self.assertEqual(self.runtime.process(event)['status'], 'accepted')
            snapshots.append(self.runtime.snapshot())
        self.assertEqual([s['metrics']['active_sessions'] for s in snapshots], [0, 1, 1, 1, 1, 0, 0])
        self.assertEqual(len(snapshots[4]['curves'][self.events[1]['session_id']]), 3)
        self.assertEqual(snapshots[4]['active_sessions'][0]['meter_energy_kwh'], 35.741)
        self.assertEqual(snapshots[-1]['metrics']['total_energy_kwh'], 35.74)
        self.assertEqual(snapshots[-1]['stations'][0]['price_per_kwh'], 0.67)
        json.dumps(snapshots, allow_nan=False)

    def test_duplicate_and_invalid_do_not_mutate_business_state(self):
        for event in self.events:
            self.runtime.process(event)
        changed_sequence = dict(self.events[0], sequence=999)
        self.assertEqual(self.runtime.process(changed_sequence)['status'], 'duplicate')
        for bad in (b'{broken', b'\xff', b'[]', b'{}'):
            self.assertEqual(self.runtime.process(bad)['status'], 'rejected')
        self.assertEqual(self.runtime.snapshot()['metrics']['stored_events'], 7)
        self.assertEqual(self.runtime.health()['revision'], 7)
        self.assertEqual(self.store.checks()['rejected_receipts'], 4)

    def test_late_price_and_restart_restore_committed_state(self):
        self.runtime.process(self.events[-1])
        self.runtime.process(self.events[0])
        self.assertEqual(self.runtime.snapshot()['stations'][0]['price_per_kwh'], 0.67)
        self.store.close()
        self.store = EventStore(self.path)
        restored = SubscriberRuntime(self.store, self.config)
        self.assertEqual(restored.snapshot()['stations'][0]['price_per_kwh'], 0.67)
        self.assertEqual(restored.process(self.events[0])['status'], 'duplicate')

    def test_connectors_independent_and_missing_start_explicit(self):
        start = self.events[1]
        other = copy.deepcopy(start)
        other['connector_id'] = 1
        other['session_id'] += '-other'
        other['event_id'] = event_id(other)
        self.runtime.process(self.events[2])  # mid-session replay: no invented start
        self.assertEqual(self.store.checks()['sessions_missing_start'], 1)
        self.assertEqual(self.runtime.snapshot()['metrics']['active_sessions'], 0)
        self.runtime.process(start)
        self.runtime.process(other)
        self.assertEqual(self.runtime.snapshot()['metrics']['active_sessions'], 2)
        self.runtime.process(self.events[5])
        active = self.runtime.snapshot()['active_sessions']
        self.assertEqual([s['connector_id'] for s in active], [1])

    def test_retry_transient_failure(self):
        original = self.store.ingest
        calls = []
        def flaky(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise OSError('injected temporary write failure')
            return original(*args, **kwargs)
        self.store.ingest = flaky
        with self.assertLogs('ev_stream.subscriber.runtime', level='ERROR'):
            self.assertEqual(self.runtime.process(self.events[0])['status'], 'accepted')
        self.assertEqual(self.store.metrics()['stored_events'], 1)
        self.assertEqual(self.runtime.health()['deliveries']['storage_errors'], 1)

    def test_failed_storage_not_acknowledged(self):
        self.store.ingest = Mock(side_effect=OSError('injected persistent failure'))
        client = Mock()
        message = SimpleNamespace(payload=b'{}', topic='test', mid=12, qos=1)
        with self.assertLogs('ev_stream.subscriber.runtime', level='ERROR'):
            self.runtime._received(client, None, message)
        self.assertTrue(self.runtime.failed.is_set())
        self.assertEqual(self.store.ingest.call_count, 3)
        client.ack.assert_not_called()
        client.disconnect.assert_called_once()

    def test_ack_only_after_receipt_commit_including_rejection(self):
        client = Mock()
        client.ack.return_value = 0
        def acknowledge(mid, qos):
            self.assertEqual(self.store.checks()['accepted_receipts'], 1)
            return 0
        client.ack.side_effect = acknowledge
        self.runtime._received(client, None, SimpleNamespace(
            payload=json.dumps(self.events[0]).encode(), topic='test', mid=1, qos=1))
        client.ack.assert_called_once_with(1, 1)
        client.ack.side_effect = None
        with self.assertLogs('ev_stream.subscriber.runtime', level='WARNING'):
            self.runtime._received(client, None, SimpleNamespace(payload=b'bad', topic='test', mid=2, qos=1))
        self.assertEqual(self.store.checks()['rejected_receipts'], 1)
        self.assertEqual(client.ack.call_count, 2)

    def test_rejected_connection_and_subscription_never_ready(self):
        client = Mock()
        with self.assertLogs('ev_stream.subscriber.runtime', level='ERROR'):
            self.runtime._connected(client, None, None, SimpleNamespace(is_failure=True), None)
        self.assertFalse(self.runtime.ready.is_set())
        self.assertTrue(self.runtime.failed.is_set())

    def test_reconnect_resubscribes_and_disconnect_clears_readiness(self):
        client = Mock()
        client.subscribe.return_value = (0, 10)
        reason = SimpleNamespace(is_failure=False, value=1)
        self.runtime._connected(client, None, None, reason, None)
        client.subscribe.assert_called_once_with(self.config['topic'], qos=1)
        self.runtime._subscribed(client, None, 10, [reason], None)
        self.assertTrue(self.runtime.ready.is_set())
        with self.assertLogs('ev_stream.subscriber.runtime', level='WARNING'):
            self.runtime._disconnected(client, None, None, 'injected network failure', None)
        self.assertFalse(self.runtime.ready.is_set())
        self.assertFalse(self.runtime.failed.is_set())
        self.runtime._connected(client, None, None, reason, None)
        self.runtime._subscribed(client, None, 11, [reason], None)
        self.assertTrue(self.runtime.ready.is_set())
        self.assertEqual(client.subscribe.call_count, 2)

    def test_subscription_downgrade_fails(self):
        client = Mock()
        with self.assertLogs('ev_stream.subscriber.runtime', level='ERROR'):
            self.runtime._subscribed(client, None, 10, [SimpleNamespace(is_failure=False, value=0)], None)
        self.assertTrue(self.runtime.failed.is_set())
        self.assertFalse(self.runtime.ready.is_set())
        client.disconnect.assert_called_once()

    def test_config_rejects_invalid_qos_and_timeout(self):
        path = Path(self.temporary.name) / 'config.json'
        for patch in ({'qos': 0}, {'timeout_seconds': 0}, {'port': True}, {'tls': 'false'}, {'topic': '#'}):
            path.write_text(json.dumps(dict(self.config, **patch)), encoding='utf-8')
            with self.assertRaises(ValueError):
                load_config(path)


if __name__ == '__main__':
    unittest.main()
