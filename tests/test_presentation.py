"""Presentation fixture checks; original application acceptance remains separate."""
from collections import Counter
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from ev_stream.generation.common import read_csv, read_events
from ev_stream.generation.events import validate


class PresentationFixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.events=list(read_events(ROOT/'data/events/presentation_events.jsonl'))
        cls.manifest=json.loads((ROOT/'data/events/presentation_manifest.json').read_text(encoding='utf-8'))

    def test_original_30_event_fixture_preserved(self):
        path=ROOT/'data/events/acceptance_events.jsonl'
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),
                         '52e8c55e0a9890ad7cd12c29b108877eec6fca943c0a4d50d8218f0a21030f25')
        self.assertEqual(len(list(read_events(path))),30)

    def test_source_identity_and_complete_lifecycles(self):
        source={e['event_id']:{k:v for k,v in e.items() if k!='sequence'}
                for e in read_events(ROOT/'data/events/events.jsonl.gz')}
        for e in self.events:
            self.assertEqual({k:v for k,v in e.items() if k!='sequence'},source[e['event_id']])
        known={r['station_id'] for r in read_csv(ROOT/'data/prepared/station_metadata.csv')}
        result=validate(self.events,known)
        self.assertEqual(result['events'],153)
        self.assertEqual(result['sessions'],17)
        self.assertEqual(len({e['station_id'] for e in self.events}),16)

    def test_window_and_explicit_original_price_bootstrap(self):
        lo=self.manifest['main_window_utc']['start']
        hi=self.manifest['main_window_utc']['end_exclusive']
        initial=set(self.manifest['bootstrap_price_event_ids'])
        self.assertEqual(len(initial),16)
        for e in self.events:
            if e['event_id'] in initial:
                self.assertEqual(e['event_type'],'price_update')
                self.assertLessEqual(e['event_time'],lo)
            else:
                self.assertGreaterEqual(e['event_time'],lo)
                self.assertLess(e['event_time'],hi)
        self.assertTrue(self.manifest['not_all_window_traffic'])

    def test_totals_and_parallel_connectors_from_selected_events(self):
        ends=[e for e in self.events if e['event_type']=='session_end']
        self.assertEqual(sum(Decimal(str(e['payload']['energy_kwh'])) for e in ends),Decimal('452.82'))
        self.assertEqual(sum(Decimal(str(e['payload']['cost_aud'])) for e in ends),Decimal('302.76'))
        active={}
        peak=0
        for e in self.events:
            if e['event_type']=='session_start':
                active[e['session_id']]=e['station_id']
            elif e['event_type']=='session_end':
                active.pop(e['session_id'])
            peak=max(peak,max(Counter(active.values()).values(),default=0))
        self.assertGreaterEqual(peak,2)
        self.assertEqual(active,{})


if __name__=='__main__':
    unittest.main()
