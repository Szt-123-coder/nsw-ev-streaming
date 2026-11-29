"""Member B: MQTT subscription and committed live state for the dashboard.
"""
import json
import logging
import math
import os
import threading
import time
from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import paho.mqtt.client as mqtt

LOG = logging.getLogger(__name__)


def json_value(value):
    """Convert query results for UI/JSON; preserve exact decimals in DuckDB."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    return value


def load_config(path):
    config = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    if not isinstance(config, dict):
        raise ValueError('MQTT config must be an object')
    if not isinstance(config.get('host'), str) or not config['host'].strip():
        raise ValueError('MQTT host is required')
    if type(config.get('port')) is not int or not 1 <= config['port'] <= 65535:
        raise ValueError('MQTT port must be 1..65535')
    if not isinstance(config.get('topic'), str) or not config['topic'] or '\x00' in config['topic']:
        raise ValueError('MQTT topic is required')
    # A publishes one literal topic; broader filters need an explicit team decision.
    if '+' in config['topic'] or '#' in config['topic']:
        raise ValueError('Use the agreed literal event topic')
    if type(config.get('qos', 1)) is not int or config.get('qos', 1) != 1:
        raise ValueError('This subscriber requires QoS 1')
    if type(config.get('tls', False)) is not bool:
        raise ValueError('tls must be boolean')
    timeout = config.get('timeout_seconds', 10)
    if type(timeout) not in (float, int) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError('timeout_seconds must be finite and positive')
    return config


class SubscriberRuntime:
    """One runtime and EventStore per process, shared with D's UI threads.

    State is derived from committed C views rather than a second mutable cache.
    C validates/decodes every delivery, including malformed input and duplicates.
    Manual QoS-1 acknowledgement happens only after a receipt commits.
    """

    def __init__(self, store, config, *, client_id='comp5339-member-b-local',
                 attempts=3, retry_delay=0.25):
        if type(attempts) is not int or attempts < 1 or not math.isfinite(retry_delay) or retry_delay < 0:
            raise ValueError('Expected positive attempts and finite nonnegative delay')
        if not client_id:
            raise ValueError('A stable, unique subscriber client_id is required')
        self.store, self.config = store, dict(config)
        self.attempts, self.retry_delay = attempts, retry_delay
        self._lock = threading.RLock()
        self.ready = threading.Event()
        self.failed = threading.Event()
        self.error = None
        self._stopping = False
        self._started = False
        self._revision = 0
        self._counts = Counter()
        self._last = None
        self._observed_stations = set()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id=client_id, clean_session=False,
                                  protocol=mqtt.MQTTv311, manual_ack=True)
        self.client.reconnect_delay_set(min_delay=1, max_delay=15)
        self.client.connect_timeout = float(config.get('timeout_seconds', 10))
        if config.get('tls', False):
            self.client.tls_set()
        username = os.environ.get('MQTT_USERNAME')
        if username:
            self.client.username_pw_set(username, os.environ.get('MQTT_PASSWORD'))
        self.client.on_connect = self._connected
        self.client.on_subscribe = self._subscribed
        self.client.on_disconnect = self._disconnected
        self.client.on_connect_fail = self._connect_failed
        self.client.on_message = self._received

    def _fail(self, message):
        with self._lock:
            self.error = str(message)
            self.ready.clear()
            self.failed.set()
        LOG.error('%s', message)

    def _connected(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            self._fail('Broker refused connection: ' + str(reason))
            client.disconnect()
            return
        rc, _ = client.subscribe(self.config['topic'], qos=1)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            self._fail('Subscribe request failed: ' + str(rc))
            client.disconnect()

    def _subscribed(self, client, userdata, mid, reasons, properties):
        if not reasons or any(r.is_failure or r.value != 1 for r in reasons):
            self._fail('Broker did not grant the required QoS 1 subscription')
            client.disconnect()
            return
        self.ready.set()
        LOG.info('Subscribed to %s', self.config['topic'])

    def _disconnected(self, client, userdata, flags, reason, properties):
        self.ready.clear()
        if not self._stopping and not self.failed.is_set():
            LOG.warning('MQTT disconnected (%s); reconnecting automatically', reason)

    def _connect_failed(self, client, userdata):
        LOG.warning('MQTT connection unavailable; retrying')

    def process(self, payload, *, source='mqtt'):
        """Persist one delivery with bounded retries; return C's outcome.

        D/tests may call this for a local fixture, but offline input must not be
        described as MQTT evidence. The caller owns store lifetime.
        """
        with self._lock:
            for attempt in range(self.attempts):
                try:
                    result = self.store.ingest(payload, source=source)
                    break
                except Exception:
                    self._counts['storage_errors'] += 1
                    LOG.exception('Storage attempt %s/%s failed', attempt + 1, self.attempts)
                    if attempt + 1 == self.attempts:
                        raise
                    time.sleep(self.retry_delay)
            self._counts[result['status']] += 1
            self._counts['deliveries'] += 1
            self._revision += result['status'] == 'accepted'
            self._last = dict(result)
            if result['status'] in ('accepted', 'duplicate'):
                event = payload if isinstance(payload, dict) else json.loads(payload)
                self._observed_stations.add(event['station_id'])
            if result['status'] == 'rejected':
                LOG.warning('Rejected event %s: %s', result['event_id'], result['error'])
            return result

    def _received(self, client, userdata, message):
        try:
            self.process(message.payload, source=message.topic)
            if message.qos != 1:
                LOG.warning('Publisher used QoS %s; delivery has weaker guarantees', message.qos)
            if message.qos:
                rc = client.ack(message.mid, message.qos)
                if rc != mqtt.MQTT_ERR_SUCCESS:
                    raise ConnectionError('MQTT acknowledgement failed: ' + str(rc))
        except Exception as exc:
            # Preserve the unacknowledged message in the broker session. Do not
            # continue out of order after a failed commit or report success.
            self._fail('Delivery processing failed: ' + repr(exc))
            client.disconnect()

    def start(self):
        if self._started:
            raise RuntimeError('Runtime already started')
        if self._stopping:
            raise RuntimeError('Create a new runtime after stop')
        self._started = True
        try:
            self.client.connect_async(self.config['host'], int(self.config['port']), keepalive=60)
            self.client.loop_start()
            deadline = time.monotonic() + float(self.config.get('timeout_seconds', 10))
            while not self.ready.wait(0.05):
                if self.failed.is_set():
                    raise ConnectionError(self.error)
                if time.monotonic() >= deadline:
                    raise TimeoutError('No successful MQTT subscription before timeout')
        except Exception as exc:
            self._fail('Subscriber startup failed: ' + repr(exc))
            self.stop()
            raise
        return self

    def stop(self):
        self._stopping = True
        self.client.disconnect()
        if self._started:
            self.client.loop_stop()
        self.ready.clear()

    def health(self):
        with self._lock:
            return dict(connected=self.ready.is_set(), failed=self.failed.is_set(),
                        error=self.error, revision=self._revision,
                        deliveries=dict(self._counts), last_result=self._last)

    def snapshot(self, station_id=None, *, include_unseen=False):
        """JSON-ready committed state for D; polling does not ingest new data.

        Default map contains only stations with received business events.
        include_unseen=True returns all 431 metadata locations.
        """
        with self._lock:
            stations = self.store.station_state(station_id)
            if not include_unseen:
                stations = [s for s in stations if s['station_id'] in self._observed_stations
                            or s['price_time'] is not None
                            or s['active_sessions'] or s['completed_sessions']]
            active = self.store.active_sessions(station_id)
            return json_value(dict(health=self.health(), metrics=self.store.metrics(),
                                   stations=stations, active_sessions=active,
                                   curves={s['session_id']: self.store.session_curve(s['session_id'])
                                           for s in active}))

    def session_curve(self, session_id):
        return json_value(self.store.session_curve(session_id))

    def historical_usage(self, station_id=None):
        return json_value(self.store.historical_usage(station_id))
