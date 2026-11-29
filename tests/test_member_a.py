"""Behavioural tests: ordering, identity, deduplication, state transitions and pacing."""
import copy
import json
import math
import sys
import tempfile
import unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
from ev_stream.generation.common import event_id,utc,write_events,read_events,write_json
from ev_stream.generation.events import make_event,sequence,validate,build
from ev_stream.generation.prepare import positive
from ev_stream.publisher.publish import replay


def start(sid='s1',conn=1,time='2026-09-14T00:00:00'):
    return make_event('session_start',time,'station',{'price_per_kwh':.6},sid,conn)


def end(sid='s1',conn=1,time='2026-09-14T00:30:00',started='2026-09-14T00:00:00'):
    return make_event('session_end',time,'station',{'energy_kwh':5},sid,conn,started)


def meter(sid='s1',conn=1,time='2026-09-14T00:10:00',started='2026-09-14T00:00:00',energy=2):
    return make_event('meter',time,'station',{'energy_kwh':energy,'soc_pct':50},sid,conn,started)


class MemberATests(unittest.TestCase):
    def test_fixed_aest_to_utc(self):
        self.assertEqual(utc('2026-09-14T00:00:00'),'2026-09-13T14:00:00+00:00')

    def test_same_second_final_meter_before_end_then_next_start(self):
        t='2026-09-14T00:30:00'
        e=sequence([start(),start('s2',time=t),meter(time=t),end(time=t),end('s2',time='2026-09-14T01:00:00',started=t)])
        self.assertEqual([x['event_type'] for x in e],['session_start','meter','session_end','session_start','session_end'])
        self.assertEqual(validate(e)['sessions'],2)

    def test_separate_connectors_can_overlap(self):
        self.assertEqual(validate(sequence([start(),start('s2',2),end(),end('s2',2)]))['sessions'],2)

    def test_overlapping_same_connector_rejected(self):
        with self.assertRaisesRegex(ValueError,'occupied'):validate(sequence([start(),start('s2'),end(),end('s2')]))

    def test_meter_before_start_rejected(self):
        with self.assertRaises(ValueError):validate(sequence([meter(),end()]))

    def test_unknown_station_rejected(self):
        with self.assertRaisesRegex(ValueError,'Unknown'):validate(sequence([start(),end()]),{'another'})

    def test_incomplete_session_rejected(self):
        with self.assertRaisesRegex(ValueError,'incomplete'):validate(sequence([start()]))

    def test_decreasing_meter_energy_rejected(self):
        e=sequence([start(),meter(energy=3),meter(time='2026-09-14T00:20:00',energy=2),end()])
        with self.assertRaisesRegex(ValueError,'decreased'):validate(e)

    def test_event_id_does_not_depend_on_replay_sequence(self):
        e=start();self.assertEqual(event_id(e),event_id(dict(e,sequence=999)))

    def test_tampered_payload_rejected(self):
        e=sequence([start(),end()]);e[0]['payload']['price_per_kwh']=99
        with self.assertRaisesRegex(ValueError,'event ID'):validate(e)

    def test_unordered_stream_rejected(self):
        e=sequence([start(),end()]);e.reverse()
        for i,x in enumerate(e,1):x['sequence']=i
        with self.assertRaises(ValueError):validate(e)

    def test_repeated_price_rejected_but_return_to_old_price_allowed(self):
        a=make_event('price_update','2026-09-14T00:00:00','station',{'price_per_kwh':.6})
        b=make_event('price_update','2026-09-14T01:00:00','station',{'price_per_kwh':.6})
        with self.assertRaisesRegex(ValueError,'Unchanged'):validate(sequence([a,b]))
        b=make_event('price_update','2026-09-14T01:00:00','station',{'price_per_kwh':.7})
        c=make_event('price_update','2026-09-14T02:00:00','station',{'price_per_kwh':.6})
        self.assertEqual(validate(sequence([a,b,c]))['events'],3)

    def test_price_dedup_is_per_station(self):
        a=make_event('price_update','2026-09-14T00:00:00','station',{'price_per_kwh':.6})
        b=make_event('price_update','2026-09-14T00:00:00','other',{'price_per_kwh':.6})
        self.assertEqual(validate(sequence([a,b]))['events'],2)

    def test_numeric_missing_and_nonfinite(self):
        for x in ('','bad','inf','NaN','0','-1'):self.assertIsNone(positive(x))
        self.assertEqual(positive('50'),50)

    def test_pacing_and_early_wakeup(self):
        now=[0.];sent=[]
        def sleep(t):now[0]+=t if t<1e-5 else t/2
        replay(range(5),lambda e,t,g:sent.append(t),.1,lambda:now[0],sleep)
        self.assertTrue(all(b-a>=.1 for a,b in zip(sent,sent[1:])))

    def test_pacing_rejects_fast_or_nan_interval(self):
        for x in (.09,float('nan')):
            with self.assertRaises(ValueError):replay([],lambda *x:None,x)

    def test_gzip_stream_roundtrip(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'e.jsonl.gz';e=sequence([start(),end()]);write_events(p,e)
            self.assertEqual(list(read_events(p)),e)

    def test_plain_json_and_event_outputs_use_lf(self):
        with tempfile.TemporaryDirectory() as folder:
            events = sequence([start(), end()])
            event_path = Path(folder) / 'events.jsonl'
            json_path = Path(folder) / 'examples.json'
            write_events(event_path, events)
            write_json(json_path, {'events': events})
            for path in (event_path, json_path):
                data = path.read_bytes()
                self.assertNotIn(b'\r\n', data)
                self.assertTrue(data.endswith(b'\n'))
            self.assertEqual(list(read_events(event_path)), events)
            self.assertEqual(json.loads(json_path.read_bytes()), {'events': events})

    def test_real_generated_stream_all_stations_and_sessions(self):
        path=ROOT/'data/events/events.jsonl.gz'
        if not path.exists():self.skipTest('Run prepare/generate/events first')
        e=list(read_events(path));r=validate(e)
        self.assertEqual(set(r['counts']),{'price_update','session_start','session_end','meter'})
        self.assertEqual(r['counts']['session_start'],r['counts']['session_end'])
        self.assertTrue(all('end_time' not in x['payload'] and 'energy_kwh' not in x['payload'] for x in e if x['event_type']=='session_start'))


if __name__=='__main__':unittest.main()
