"""Member C: transactional DuckDB storage and dashboard query interface.

One EventStore is shared by subscriber/dashboard threads in a single process.
No MQTT or dashboard implementation is required to use this module.
"""
import csv
import hashlib
import json
import math
import shutil
import threading
from datetime import datetime
from pathlib import Path

import duckdb

from ev_stream.generation.common import event_id

ROOT = Path(__file__).resolve().parents[3]
DEFAULT_DB = ROOT / 'database' / 'assignment2.duckdb'
KINDS = {'price_update', 'session_start', 'meter', 'session_end'}
FIELDS = ('event_id schema_version sequence event_type event_time station_id connector_id '
          'session_id session_start_time price_per_kwh wholesale_per_kwh vehicle_model '
          'voltage_v current_a power_kw energy_kwh soc_pct charge_minutes avg_kw peak_kw '
          'cost_aud charge_end_time currency raw_event').split()
TYPES = dict(event_time='TIMESTAMPTZ', session_start_time='TIMESTAMPTZ',
             charge_end_time='TIMESTAMPTZ', sequence='BIGINT', connector_id='INTEGER',
             raw_event='JSON', **{k: 'DOUBLE' for k in (
                 'price_per_kwh', 'wholesale_per_kwh', 'voltage_v', 'current_a', 'power_kw',
                 'energy_kwh', 'soc_pct', 'charge_minutes', 'avg_kw', 'peak_kw', 'cost_aud')})


def sha256(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1048576), b''):
            h.update(block)
    return h.hexdigest()


def timestamp(value):
    if not isinstance(value, str):
        raise ValueError('Timestamp must be an ISO 8601 string with timezone')
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError('Timestamp must include timezone')
    return dt


def validate_event(e, stations):
    """Validate a single delivery; incomplete streams and late events are allowed."""
    if not isinstance(e, dict):
        raise ValueError('Message must be a JSON object')
    required = {'schema_version', 'event_id', 'sequence', 'event_type', 'event_time',
                'station_id', 'connector_id', 'session_id', 'session_start_time', 'payload'}
    if not required <= e.keys():
        raise ValueError('Missing envelope fields: ' + ', '.join(sorted(required - e.keys())))
    if e['schema_version'] != '1.0' or e['event_type'] not in KINDS:
        raise ValueError('Unsupported schema or event type')
    if type(e['sequence']) is not int or not 1 <= e['sequence'] <= 9223372036854775807:
        raise ValueError('sequence must be a positive integer')
    if not isinstance(e['station_id'], str) or e['station_id'] not in stations:
        raise ValueError('Unknown station_id')
    if not isinstance(e['event_id'], str) or e['event_id'] != event_id(e):
        raise ValueError('Content-mismatched event_id')
    when = timestamp(e['event_time'])
    p = e['payload']
    if not isinstance(p, dict):
        raise ValueError('payload must be an object')
    kind = e['event_type']
    numeric = {
        'price_update': ('price_per_kwh', 'wholesale_per_kwh'),
        'session_start': ('price_per_kwh',),
        'meter': ('voltage_v', 'current_a', 'power_kw', 'energy_kwh', 'soc_pct'),
        'session_end': ('charge_minutes', 'energy_kwh', 'avg_kw', 'peak_kw', 'price_per_kwh', 'cost_aud'),
    }[kind]
    for key in numeric:
        value = p.get(key)
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError(f'{key} must be finite numeric')
        if key != 'wholesale_per_kwh' and value < 0:
            raise ValueError(f'{key} must be nonnegative')
        if key in ('price_per_kwh', 'wholesale_per_kwh') and abs(value) >= 999999:
            raise ValueError(f'{key} exceeds decimal storage range')
        if key in ('energy_kwh', 'cost_aud') and abs(value) >= 999999999999:
            raise ValueError(f'{key} exceeds decimal storage range')
    if 'price_per_kwh' in numeric and p['price_per_kwh'] <= 0:
        raise ValueError('price_per_kwh must be positive')
    if kind != 'meter' and p.get('currency') != 'AUD':
        raise ValueError('currency must be AUD')
    if kind == 'price_update':
        if any(e[k] is not None for k in ('session_id', 'connector_id', 'session_start_time')):
            raise ValueError('Price updates must be station-level')
    else:
        if not isinstance(e['session_id'], str) or not e['session_id']:
            raise ValueError('session_id must be a nonempty string')
        if type(e['connector_id']) is not int or not 1 <= e['connector_id'] <= stations[e['station_id']]:
            raise ValueError('connector_id outside simulated station capacity')
        started = timestamp(e['session_start_time'])
        if started > when or (kind == 'session_start' and started != when):
            raise ValueError('Inconsistent session_start_time')
        if kind == 'session_start' and not isinstance(p.get('vehicle_model'), str):
            raise ValueError('vehicle_model must be a string')
        if kind == 'meter' and not 0 <= p['soc_pct'] <= 100:
            raise ValueError('soc_pct outside 0..100')
        if kind == 'session_end' and not started <= timestamp(p.get('charge_end_time')) <= when:
            raise ValueError('charge_end_time outside session interval')


class EventStore:
    """Persist receipts plus unique valid events; query committed state synchronously."""

    def __init__(self, path=DEFAULT_DB, *, a1_path=ROOT / 'data/assignment1/task4.duckdb',
                 metadata_path=ROOT / 'data/prepared/station_metadata.csv'):
        self.path = Path(path)
        self._lock = threading.RLock()
        a1_path, metadata_path = Path(a1_path), Path(metadata_path)
        if self.path.resolve() == a1_path.resolve():
            raise ValueError('A2 destination must differ from the original A1 database')
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            if not a1_path.exists():
                raise FileNotFoundError('Restore A1 first: python tools/restore_a1_inputs.py')
            # Exclusive creation avoids overwriting an existing database.
            with self.path.open('xb') as target, a1_path.open('rb') as source:
                shutil.copyfileobj(source, target)
        self.con = duckdb.connect(str(self.path))
        self.con.execute("SET TimeZone='UTC'")
        try:
            initialized = self.con.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema='a2' AND table_name='provenance'"
            ).fetchone()[0]
            if not initialized:
                self._initialize(a1_path, metadata_path)
            version = self.con.execute("SELECT value FROM a2.provenance WHERE key='schema_version'").fetchone()
            if version != ('1',):
                raise ValueError('Unsupported or incomplete C database schema')
            self.stations = dict(self.con.execute('SELECT station_id, connectors FROM a2.station_metadata').fetchall())
        except Exception:
            self.con.close()
            raise

    def _initialize(self, a1_path, metadata_path):
        with metadata_path.open(encoding='utf-8-sig', newline='') as f:
            metadata = list(csv.DictReader(f))
        if not metadata or any(int(r['connectors']) < 1 for r in metadata):
            raise ValueError('Missing station metadata or invalid connector capacity')
        self.con.execute('BEGIN')
        try:
            self.con.execute((ROOT / 'database/schema.sql').read_text(encoding='utf-8'))
            self.con.executemany('INSERT INTO a2.station_metadata VALUES (?,?,?,?,?,?,?,?,?,?,?,?)', [
                [r[k] or None for k in ('station_id','name','address','operator','plug_types',
                 'latitude','longitude','sa4_code','sa4_name','connectors','max_kw','site_type')]
                for r in metadata])
            unmatched = self.con.execute('''SELECT count(*) FROM a2.station_metadata m
                LEFT JOIN core.charging_location l USING (station_id) WHERE l.station_id IS NULL''').fetchone()[0]
            if unmatched:
                raise ValueError(f'{unmatched} simulated stations do not match A1')
            self.con.executemany('INSERT INTO a2.provenance VALUES (?,?)', [
                ('schema_version', '1'), ('a1_sha256', sha256(a1_path)),
                ('station_metadata_sha256', sha256(metadata_path)),
                ('duckdb_version', duckdb.__version__),
                ('created_at_utc', self.con.execute('SELECT current_timestamp::VARCHAR').fetchone()[0]),
            ])
            self.con.execute('COMMIT')
        except Exception:
            self.con.execute('ROLLBACK')
            raise

    def ingest(self, message, *, source='mqtt'):
        """Accept dict, UTF-8 bytes or JSON text. Return accepted/duplicate/rejected.

        Invalid messages are committed to receipts and do not crash the subscriber.
        Database/IO failures raise: the caller must log/retry instead of claiming success.
        """
        return self.ingest_many([message], source=source)[0]

    def ingest_many(self, messages, *, source='offline'):
        """Atomically store one bounded batch. Call repeatedly for large streams."""
        with self._lock:
            return self._ingest_many(messages, str(source))

    def _ingest_many(self, messages, source):
        events, receipts, results = [], [], []
        self.con.execute('BEGIN')
        try:
            # Lookups only for identities in this batch; do not load the full database.
            parsed = []
            for message in messages:
                if isinstance(message, bytes):
                    raw = message.decode('utf-8', errors='backslashreplace')
                elif isinstance(message, str):
                    raw = message
                else:
                    raw = json.dumps(message, ensure_ascii=False, default=str)
                parsed.append((message, raw))
            candidates = []
            for message, raw in parsed:
                e, error = None, None
                try:
                    if isinstance(message, bytes):
                        message.decode('utf-8')  # malformed UTF-8 is rejected, not silently repaired
                    e = json.loads(raw)
                    validate_event(e, self.stations)
                except (ValueError, TypeError, KeyError, OverflowError) as exc:
                    error = str(exc)
                candidates.append((e, raw, error))
            ids = [e['event_id'] for e, _, error in candidates if error is None]
            seen = set(r[0] for r in self.con.execute(
                'SELECT event_id FROM a2.events WHERE event_id IN (SELECT unnest(?::VARCHAR[]))', [ids]).fetchall())
            sids = list({e['session_id'] for e, _, error in candidates if error is None and e['session_id']})
            identities = {r[0]: r[1:] for r in self.con.execute('''SELECT DISTINCT session_id,
                station_id, connector_id, session_start_time::VARCHAR FROM a2.events
                WHERE session_id IN (SELECT unnest(?::VARCHAR[]))''', [sids]).fetchall()}
            for e, raw, error in candidates:
                eid = e.get('event_id') if isinstance(e, dict) else None
                eid = eid if isinstance(eid, str) else None
                if error is None and e['session_id']:
                    # Compare timestamp instants, including timestamps serialized by DuckDB.
                    identity = (e['station_id'], e['connector_id'], timestamp(e['session_start_time']))
                    existing = identities.get(e['session_id'])
                    if existing and (existing[0], existing[1], timestamp(existing[2])) != identity:
                        error = 'session_id conflicts with an existing station/connector/start'
                    else:
                        identities[e['session_id']] = identity[:2] + (e['session_start_time'],)
                status = 'rejected' if error else ('duplicate' if eid in seen else 'accepted')
                if status == 'accepted':
                    seen.add(eid)
                    row = dict.fromkeys(FIELDS)
                    row.update({k: e[k] for k in FIELDS[:9]})
                    payload_keys = {
                        'price_update': ('price_per_kwh','wholesale_per_kwh','currency'),
                        'session_start': ('price_per_kwh','vehicle_model','currency'),
                        'meter': ('voltage_v','current_a','power_kw','energy_kwh','soc_pct'),
                        'session_end': ('charge_minutes','energy_kwh','avg_kw','peak_kw',
                                        'price_per_kwh','cost_aud','charge_end_time','currency'),
                    }[e['event_type']]
                    for k in payload_keys:
                        row[k] = e['payload'][k]
                    row['raw_event'] = e
                    events.append(row)
                receipts.append(dict(source=source, event_id=eid, status=status, error=error, raw_message=raw))
                results.append(dict(event_id=eid, status=status, error=error))
            if events:
                expressions = []
                for k in FIELDS:
                    extract = f"value->'$.{k}'" if k == 'raw_event' else f"value->>'$.{k}'"
                    expressions.append(f'CAST({extract} AS {TYPES.get(k, "VARCHAR")})')
                self.con.execute('INSERT INTO a2.events (' + ','.join(FIELDS) + ') SELECT ' +
                                 ','.join(expressions) + ' FROM json_each(?)', [json.dumps(events, allow_nan=False)])
            if receipts:
                self.con.execute('''INSERT INTO a2.receipts(source,event_id,status,error,raw_message)
                    SELECT value->>'source', value->>'event_id', value->>'status',
                           value->>'error', value->>'raw_message' FROM json_each(?)''',
                                 [json.dumps(receipts, ensure_ascii=False)])
            self.con.execute('COMMIT')
            return results
        except Exception:
            self.con.execute('ROLLBACK')
            raise

    def _query(self, sql, params=None):
        with self._lock:
            result = self.con.execute(sql, params or [])
            names = [c[0] for c in result.description]
            return [dict(zip(names, row)) for row in result.fetchall()]

    def metrics(self):
        return self._query('SELECT * FROM a2.metrics')[0]

    def station_state(self, station_id=None):
        return self._query('SELECT * FROM a2.station_state' +
                           (' WHERE station_id=?' if station_id else '') + ' ORDER BY station_id',
                           [station_id] if station_id else [])

    def active_sessions(self, station_id=None):
        return self._query('SELECT * FROM a2.active_sessions' +
                           (' WHERE station_id=?' if station_id else '') + ' ORDER BY start_time,session_id',
                           [station_id] if station_id else [])

    def session_curve(self, session_id):
        return self._query('''SELECT event_time, energy_kwh, soc_pct, power_kw, voltage_v, current_a
            FROM a2.events WHERE session_id=? AND event_type='meter' ORDER BY event_time,event_id''', [session_id])

    def historical_usage(self, station_id=None):
        return self._query('SELECT * FROM a2.daily_usage' +
                           (' WHERE station_id=?' if station_id else '') + ' ORDER BY day_utc,station_id',
                           [station_id] if station_id else [])

    def history(self, station_id, start, end, limit=1000):
        """Station event history in [start,end), with a bounded result size."""
        if timestamp(start) >= timestamp(end) or type(limit) is not int or not 1 <= limit <= 10000:
            raise ValueError('Expected start < end and limit in 1..10000')
        return self._query('''SELECT * FROM a2.events WHERE station_id=?
            AND event_time>=?::TIMESTAMPTZ AND event_time<?::TIMESTAMPTZ
            ORDER BY event_time,sequence,event_id LIMIT ?''', [station_id,start,end,limit])

    def checks(self):
        return self._query('''SELECT
            (SELECT count(*) FROM core.charging_location) AS a1_stations,
            (SELECT count(*) FROM a2.stations) AS mapped_stations,
            (SELECT count(*) FROM a2.station_metadata m LEFT JOIN core.charging_location l
                USING (station_id) WHERE l.station_id IS NULL) AS unmatched_stations,
            (SELECT count(*) FROM a2.events e LEFT JOIN core.charging_location l
                USING (station_id) WHERE l.station_id IS NULL) AS unmatched_events,
            (SELECT count(*) FROM a2.receipts WHERE status='accepted') AS accepted_receipts,
            (SELECT count(*) FROM a2.receipts WHERE status='duplicate') AS duplicate_receipts,
            (SELECT count(*) FROM a2.receipts WHERE status='rejected') AS rejected_receipts,
            (SELECT count(*) FROM a2.sessions WHERE start_time IS NULL) AS sessions_missing_start,
            (SELECT count(*) FROM (SELECT station_id,connector_id,count(*) n
                FROM a2.active_sessions GROUP BY 1,2 HAVING n>1)) AS conflicting_active_connectors''')[0]

    def close(self):
        with self._lock:
            self.con.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
