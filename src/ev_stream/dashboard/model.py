"""Presentation rules for D. Business totals come from C's EventStore."""
from datetime import datetime, timezone
import re
import threading


COLORS = {'unknown': '#8793a5', 'idle': '#16826a', 'active': '#d68a19'}
LABELS = {'unknown': 'No received status', 'idle': 'No active sessions', 'active': 'Active session'}


def iso(value):
    return value.isoformat() if isinstance(value, (datetime,)) else str(value) if value is not None else None


def has_source_name(row):
    return bool((row.get('name') or '').strip())


def short_address(address, limit=40):
    """Street and locality only: drop country, 'NSW 2017' and trailing postcodes."""
    text = re.sub(r',?\s*Australia\s*$', '', (address or '').strip(), flags=re.I)
    text = re.sub(r'\s*,?\s*NSW\s*\d{4}\s*$', '', text, flags=re.I)
    text = re.sub(r',\s*\d{4}\s*$', '', text).strip(' ,')
    text = ', '.join(p.strip() for p in text.split(',')[:2] if p.strip())
    return text if len(text) <= limit else text[:limit - 1].rstrip(' ,') + '\u2026'


def display_name(row):
    """A1 name when present, otherwise a short synthetic operator + address label.

    The instructor permits sensible synthetic names; the source name stays null.
    """
    if has_source_name(row):
        return row['name'].strip()
    parts = [p for p in ((row.get('operator') or '').strip(), short_address(row.get('address'))) if p]
    return ' \u00b7 '.join(parts) or row['station_id']


def charger_summary(row):
    """A1 charger type, rating and simulated connector count; never a plug type."""
    parts = []
    if row.get('charger_type'):
        parts.append(str(row['charger_type']))
    if row.get('max_kw') is not None:
        parts.append(f"{float(row['max_kw']):g} kW")
    if row.get('connectors'):
        parts.append(f"{row['connectors']} connectors")
    return ' \u00b7 '.join(parts) or None


def station_status(row):
    if row.get('active_sessions', 0):
        return 'active'
    if row.get('price_time') is not None or row.get('completed_sessions', 0):
        return 'idle'
    return 'unknown'


class TransportStatus:
    """Optional B-facing status adapter; a queryable DB never implies connected MQTT."""

    def __init__(self):
        self._lock = threading.Lock()
        self._state = dict(connection='Not connected', last_received=None, event_time=None,
                           deliveries=0, accepted=0, duplicates=0, rejected=0, error=None)

    def connection(self, state, error=None):
        with self._lock:
            self._state.update(connection=state, error=error)

    def delivery(self, result, event_time=None):
        with self._lock:
            self._state['last_received'] = datetime.now(timezone.utc).isoformat(timespec='seconds')
            self._state['deliveries'] += 1
            key = {'accepted': 'accepted', 'duplicate': 'duplicates', 'rejected': 'rejected'}[result['status']]
            self._state[key] += 1
            if event_time and result['status'] == 'accepted':
                previous = self._state['event_time']
                if previous is None or datetime.fromisoformat(event_time) > datetime.fromisoformat(previous):
                    self._state['event_time'] = event_time

    def snapshot(self):
        with self._lock:
            return dict(self._state)


def health_to_status(health):
    """Translate B's SubscriberRuntime.health() into D's transport-status fields.

    B does not record wall-clock receipt time or simulation time, so those stay
    None instead of being guessed from polling.
    """
    counts = health.get('deliveries') or {}
    if health.get('failed'):
        connection = 'Subscriber failed'
    elif health.get('connected'):
        connection = 'MQTT subscribed \u00b7 B application subscriber'
    else:
        connection = 'MQTT disconnected \u00b7 reconnecting'
    return dict(connection=connection, last_received=None, event_time=None,
                deliveries=counts.get('deliveries', 0), accepted=counts.get('accepted', 0),
                duplicates=counts.get('duplicate', 0), rejected=counts.get('rejected', 0),
                error=health.get('error'))


def select_session(active, station_id, requested=None, retained=None):
    """Retain a selected finished curve, but never carry it to another station."""
    retained = retained or {}
    choices = {r['session_id']: f"Connector {r['connector_id']} · Active" for r in active}
    same_station = retained.get('station_id') == station_id
    if same_station and retained.get('session_id'):
        old = retained['session_id']
        choices.setdefault(old, retained.get('label', old).replace('Active', 'Completed'))
    value = requested if requested in choices else next(iter(choices), None)
    selected = dict(station_id=station_id, session_id=value, label=choices.get(value))
    return [{'label': label, 'value': sid} for sid, label in choices.items()], value, selected


class DashboardModel:
    def __init__(self, store, *, mode='offline', status_provider=None):
        if mode not in ('offline', 'live'):
            raise ValueError('Expected offline or live mode')
        self.store = store
        self.mode = mode
        self.status_provider = status_provider

    def snapshot(self, selected_station=None, requested_session=None, retained=None):
        metrics = self.store.metrics()
        stations = self.store.station_state()
        by_id = {r['station_id']: r for r in stations}
        if selected_station not in by_id:
            selected_station = next((r['station_id'] for r in stations if station_status(r) == 'active'), None)
            selected_station = selected_station or next((r['station_id'] for r in stations if station_status(r) != 'unknown'), None)
        selected = by_id.get(selected_station)
        active = self.store.active_sessions(selected_station) if selected else []
        options, session, retained = select_session(active, selected_station, requested_session, retained)
        curve = self.store.session_curve(session) if session else []
        history = self.store.historical_usage(selected_station) if selected else []
        transport = self.status_provider() if self.status_provider else dict(
            connection='Offline snapshot' if self.mode == 'offline' else 'Status not supplied by subscriber',
            last_received=None, event_time=None, error=None)
        return dict(metrics=metrics, stations=stations, selected=selected, active=active,
                    options=options, session=session, retained=retained, curve=curve,
                    history=history, transport=transport, mode=self.mode)
