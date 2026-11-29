"""Storage acceptance tests using A's real seven-message sample and A1 schema."""
import copy
import json
import sys
import tempfile
import threading
import unittest
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from ev_stream.generation.common import event_id, read_events
from ev_stream.storage import EventStore
from ev_stream.storage.store import sha256


def changed(event, **fields):
    e = copy.deepcopy(event)
    e.update(fields)
    e['event_id'] = event_id(e)
    return e


class MemberCTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.demo = list(read_events(ROOT / 'data/events/demo_events.jsonl'))
        cls.station = cls.demo[0]['station_id']
        cls.session = cls.demo[1]['session_id']

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'test.duckdb'
        self.store = EventStore(self.path)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_a1_unchanged_and_station_mapping(self):
        before = sha256(ROOT / 'data/assignment1/task4.duckdb')
        self.store.ingest_many(self.demo)
        checks = self.store.checks()
        self.assertEqual((checks['a1_stations'], checks['mapped_stations'], checks['unmatched_events']), (1956,431,0))
        self.assertEqual(before, sha256(ROOT / 'data/assignment1/task4.duckdb'))
        self.assertEqual(self.store.con.execute('SELECT count(*) FROM core.charger_record').fetchone()[0],
                         self.store.con.execute('SELECT count(*) FROM staging.task2_charger_record_source').fetchone()[0])

    def test_live_transitions_curve_and_completed_totals(self):
        self.store.ingest_many(self.demo[:5])
        self.assertEqual(self.store.metrics()['active_sessions'], 1)
        self.assertEqual(self.store.metrics()['completed_sessions'], 0)
        self.assertEqual(self.store.metrics()['total_energy_kwh'], 0)
        self.assertEqual(len(self.store.session_curve(self.session)), 3)
        self.assertEqual(self.store.active_sessions()[0]['meter_energy_kwh'], Decimal('35.741'))
        self.assertEqual(self.store.station_state(self.station)[0]['active_sessions'], 1)
        self.store.ingest_many(self.demo[5:])
        result = self.store.metrics()
        self.assertEqual((result['stored_events'],result['active_sessions'],result['completed_sessions']), (7,0,1))
        self.assertEqual(result['total_energy_kwh'], Decimal('35.74'))
        self.assertEqual(result['total_cost_aud'], Decimal('24.30'))
        self.assertEqual(self.store.historical_usage()[0]['total_energy_kwh'], Decimal('35.74'))
        self.assertEqual(self.store.station_state(self.station)[0]['price_per_kwh'], Decimal('.67'))

    def test_duplicate_and_changed_sequence_are_idempotent(self):
        self.store.ingest_many(self.demo)
        replay = [dict(e, sequence=999) for e in self.demo]
        self.assertTrue(all(r['status']=='duplicate' for r in self.store.ingest_many(replay)))
        self.assertEqual(self.store.metrics()['stored_events'], 7)
        self.assertEqual(self.store.checks()['duplicate_receipts'], 7)
        self.assertEqual(self.store.con.execute('SELECT count(*) FROM a2.receipts').fetchone()[0], 14)

    def test_out_of_order_and_restart(self):
        self.store.ingest_many(reversed(self.demo))
        self.store.close()
        self.store = EventStore(self.path)
        self.assertEqual(self.store.metrics()['completed_sessions'], 1)
        self.assertEqual(self.store.station_state(self.station)[0]['price_per_kwh'], Decimal('.67'))
        self.assertEqual(len(self.store.session_curve(self.session)), 3)

    def test_malformed_unknown_and_tampered_are_audited(self):
        unknown = changed(self.demo[0], station_id='missing')
        tampered = copy.deepcopy(self.demo[0]); tampered['payload']['price_per_kwh'] = 99
        bad_soc = copy.deepcopy(self.demo[2]); bad_soc['payload']['soc_pct'] = 101
        bad_soc['event_id'] = event_id(bad_soc)
        results = self.store.ingest_many(['{broken', b'\xff', '[]', unknown, tampered, bad_soc, self.demo[0]])
        self.assertEqual([r['status'] for r in results], ['rejected']*6+['accepted'])
        self.assertEqual(self.store.checks()['rejected_receipts'], 6)
        self.assertEqual(self.store.con.execute('SELECT raw_message FROM a2.receipts ORDER BY receipt_id LIMIT 1').fetchone()[0], '{broken')

    def test_session_identity_conflict_rejected(self):
        self.store.ingest(self.demo[1])
        self.assertEqual(self.store.ingest(changed(self.demo[2],connector_id=1))['status'], 'rejected')
        self.assertEqual(self.store.metrics()['stored_events'], 1)

    def test_extra_fields_preserved_without_polluting_typed_columns(self):
        e = copy.deepcopy(self.demo[0])
        e['energy_kwh'] = 'envelope extension'
        e['payload']['energy_kwh'] = {'unsupported': 'price payload extension'}
        e['event_id'] = event_id(e)
        self.assertEqual(self.store.ingest(e)['status'], 'accepted')
        energy, raw = self.store.con.execute('SELECT energy_kwh,raw_event FROM a2.events').fetchone()
        self.assertIsNone(energy)
        self.assertEqual(json.loads(raw), e)

    def test_independent_connectors(self):
        first = self.demo[1]
        second = changed(first, connector_id=1, session_id='second-session')
        self.store.ingest_many([first, second])
        self.assertEqual(self.store.metrics()['active_sessions'], 2)
        self.store.ingest(self.demo[5])
        self.assertEqual(self.store.metrics()['active_sessions'], 1)
        self.assertEqual(self.store.active_sessions()[0]['session_id'], 'second-session')

    def test_station_history_time_bounds_and_parameters(self):
        self.store.ingest_many(self.demo)
        rows = self.store.history(self.station, self.demo[0]['event_time'], self.demo[5]['event_time'])
        self.assertEqual(len(rows), 5)
        self.assertEqual(self.store.station_state("' OR 1=1 --"), [])
        self.assertEqual(self.store.session_curve("' OR 1=1 --"), [])
        with self.assertRaises(ValueError):
            self.store.history(self.station, self.demo[5]['event_time'], self.demo[0]['event_time'])

    def test_failed_write_rolls_back_whole_batch(self):
        self.store.con.execute('DROP TABLE a2.receipts')
        with self.assertRaises(Exception):
            self.store.ingest_many(self.demo)
        self.assertEqual(self.store.metrics()['stored_events'], 0)

    def test_shared_store_thread_serialization(self):
        results = []
        threads = [threading.Thread(target=lambda: results.append(self.store.ingest_many(self.demo))) for _ in range(2)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(len(results), 2)
        self.assertEqual(self.store.metrics()['stored_events'], 7)
        self.assertEqual(self.store.checks()['duplicate_receipts'], 7)

    def test_source_destination_guard(self):
        with self.assertRaises(ValueError):
            EventStore(ROOT / 'data/assignment1/task4.duckdb')


if __name__ == '__main__':
    unittest.main()
