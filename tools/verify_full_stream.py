"""Independently verify a completed real MQTT replay, without importing events.

Stop the publisher and subscriber cleanly before opening the received database.
Use a new --output filename on every verification run. No database is modified.
"""
import argparse
from collections import Counter
import csv
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from ev_stream.generation.common import read_events


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024*1024), b''):
            h.update(block)
    return h.hexdigest()


def verify(db, run, output):
    if output.exists():
        raise FileExistsError('Choose a fresh output JSON filename')
    source_path = ROOT / 'data/events/events.jsonl.gz'
    source = list(read_events(source_path))
    expected = {e['event_id']: e for e in source}
    assert len(source) == len(expected) == 45311, 'Unexpected source workload'
    ids = [e['event_id'] for e in source]
    scope = json.loads((run / 'run_scope.json').read_text())
    assert digest(source_path) == scope['event_stream_sha256']
    assert digest(ROOT / 'src/ev_stream/dashboard/app.py') == scope['dashboard_app_sha256']
    pub = json.loads((run / 'publisher/publish_summary.json').read_text())
    assert pub['status'] == 'passed' and pub['all_events_acknowledged']
    assert pub['published_acknowledged'] == len(source)
    with (run / 'publisher/publish_log.csv').open(newline='', encoding='utf-8') as stream:
        published = list(csv.DictReader(stream))
    assert [e['event_id'] for e in published] == ids, 'Publication order differs'
    assert all(e['acknowledged'] == 'True' for e in published)
    sent_times = [float(e['monotonic_seconds']) for e in published]
    gaps = [b-a for a, b in zip(sent_times, sent_times[1:])]
    assert min(gaps) >= 0.1-1e-7, 'Minimum publication interval violated'
    assert all(abs(float(row['gap_seconds'])-gap) < 1e-6
               for row, gap in zip(published[1:], gaps))
    config = json.loads((run / 'mqtt_config.json').read_text())
    with (ROOT / 'data/generated/sessions.csv').open(newline='', encoding='utf-8-sig') as stream:
        sessions = list(csv.DictReader(stream))
    expected_sessions = {s['session_id']: (Decimal(s['energy_kwh']), Decimal(s['cost_aud']))
                         for s in sessions}
    energy = sum((v[0] for v in expected_sessions.values()), Decimal(0))
    cost = sum((v[1] for v in expected_sessions.values()), Decimal(0))

    with duckdb.connect(str(db), read_only=True) as con:
        actual = {eid: json.loads(raw) for eid, raw in con.execute(
            'SELECT event_id,raw_event::VARCHAR FROM a2.events').fetchall()}
        assert actual == expected, 'Received payload set differs from source'
        accepted_ids = [r[0] for r in con.execute(
            "SELECT event_id FROM a2.receipts WHERE status='accepted' ORDER BY receipt_id").fetchall()]
        assert accepted_ids == ids, 'First accepted delivery order differs from source'
        receipts = dict(con.execute('SELECT status,count(*) FROM a2.receipts GROUP BY status').fetchall())
        assert receipts.get('accepted') == len(source) and not receipts.get('rejected', 0)
        sources = {r[0] for r in con.execute('SELECT DISTINCT source FROM a2.receipts').fetchall()}
        assert sources == {config['topic']}, 'Offline or unexpected receipt source present'
        q = con.execute('SELECT * FROM a2.metrics')
        metrics = dict(zip([c[0] for c in q.description], q.fetchone()))
        assert metrics['stored_events'] == 45311
        assert metrics['active_sessions'] == 0 and metrics['completed_sessions'] == 5138
        assert metrics['total_energy_kwh'] == energy == Decimal('129668.43')
        assert metrics['total_cost_aud'] == cost == Decimal('88797.80')
        actual_sessions = {sid: (e, c) for sid, e, c in con.execute(
            'SELECT session_id,final_energy_kwh,cost_aud FROM a2.sessions WHERE end_time IS NOT NULL').fetchall()}
        assert actual_sessions == expected_sessions, 'Per-session totals differ'
        counts = dict(con.execute('SELECT event_type,count(*) FROM a2.events GROUP BY event_type').fetchall())
        assert counts == dict(Counter(e['event_type'] for e in source))
        for table in ('a2.events', 'a2.station_metadata'):
            assert con.execute(f'''SELECT count(*) FROM {table} x
                LEFT JOIN core.charging_location l USING(station_id)
                WHERE l.station_id IS NULL''').fetchone()[0] == 0
        assert con.execute('SELECT count(*) FROM a2.station_metadata').fetchone()[0] == 431
        preserved = []
        a1_path = ROOT / 'data/assignment1/task4.duckdb'
        with duckdb.connect(str(a1_path), read_only=True) as original:
            tables = original.execute('''SELECT table_schema,table_name FROM information_schema.tables
                WHERE table_type='BASE TABLE' ORDER BY 1,2''').fetchall()
            for schema, name in tables:
                quoted = '"'+schema.replace('"','""')+'"."'+name.replace('"','""')+'"'
                columns = original.execute(f'DESCRIBE {quoted}').fetchall()
                assert con.execute(f'DESCRIBE {quoted}').fetchall() == columns
                identifiers = ','.join('"'+c[0].replace('"','""')+'"' for c in columns)
                query = f'SELECT count(*),bit_xor(hash({identifiers})) FROM {quoted}'
                before = original.execute(query).fetchone()
                assert before == con.execute(query).fetchone(), 'A1 table changed: '+quoted
                preserved.append({'table': schema+'.'+name, 'rows': before[0], 'row_hash_xor': str(before[1])})
        provenance = dict(con.execute('SELECT key,value FROM a2.provenance').fetchall())
        assert provenance['a1_sha256'] == digest(a1_path)

    snapshot = json.loads((run / 'final_snapshot.json').read_text())
    assert not snapshot['health']['failed']
    assert snapshot['metrics']['stored_events'] == len(source)
    assert snapshot['health']['deliveries']['accepted'] == len(source)
    assert (run / 'subscriber.log').read_text().count('Subscriber ready; start A publisher now.') == 1
    result = {
        'status': 'passed', 'full_stream_replayed': True,
        'transport': 'Actual A publisher -> real local MQTT broker -> B SubscriberRuntime -> C EventStore -> D dashboard',
        'offline_import_into_destination': False, 'subscriber_restarts_during_final_run': 0,
        'published_events': len(published), 'stored_events': len(actual),
        'station_count': 431, 'completed_sessions': len(actual_sessions),
        'event_counts': counts, 'receipts': receipts,
        'full_payloads_equal': True, 'all_session_totals_equal': True,
        'published_and_first_accepted_order_match_source': True,
        'minimum_send_gap_seconds': min(gaps),
        'first_to_last_send_seconds': sent_times[-1]-sent_times[0],
        'started_at_utc': pub['started_at_utc'], 'finished_at_utc': pub['finished_at_utc'],
        'metrics': metrics, 'a1_tables_preserved': preserved,
        'event_stream_sha256': digest(source_path), 'database_sha256': digest(db),
        'dashboard_app_sha256': scope['dashboard_app_sha256'],
        'verification_scope': 'One ready-subscriber loopback run; not durable offline queuing or a universal failure-recovery guarantee.',
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2, default=str)+'\n', encoding='utf-8')
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, required=True)
    parser.add_argument('--run', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(verify(args.db, args.run, args.output), indent=2, default=str))
