"""D-only MQTT diagnostic adapter. This is NOT B's production subscriber."""
import json
import logging
import os
import threading
import uuid

import paho.mqtt.client as mqtt

from .model import TransportStatus

LOG = logging.getLogger(__name__)


class DemoMqttAdapter:
    """One broker connection, one shared store, explicit status and manual QoS1 ACK.

    No durable reconnect/resume policy is claimed. B replaces this adapter in
    the final application; create_app accepts B's own status provider.
    """

    def __init__(self, store, config, *, on_delivery=None):
        if not config.get('topic') or int(config.get('qos', 1)) != 1:
            raise ValueError('The D diagnostic requires a topic and QoS 1')
        self.store, self.config = store, dict(config)
        self.status = TransportStatus()
        self.ready = threading.Event()
        self.on_delivery = on_delivery
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id='d-demo-' + uuid.uuid4().hex[:12],
                                  protocol=mqtt.MQTTv311, reconnect_on_failure=False,
                                  manual_ack=True)
        self.client.on_connect = self._connect
        self.client.on_subscribe = self._subscribe
        self.client.on_disconnect = self._disconnect
        self.client.on_message = self._message
        if config.get('tls'):
            self.client.tls_set()
        if os.environ.get('MQTT_USERNAME'):
            self.client.username_pw_set(os.environ['MQTT_USERNAME'], os.environ.get('MQTT_PASSWORD'))
        self.client.connect_timeout = float(config.get('timeout_seconds', 10))

    def _connect(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            self.status.connection('Connection rejected', str(reason))
            return
        self.status.connection('Subscribing')
        rc, _ = client.subscribe(self.config['topic'], qos=1)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            self.status.connection('Subscription failed', f'MQTT subscribe rc={rc}')

    def _subscribe(self, client, userdata, mid, reasons, properties):
        if not reasons or any(r.is_failure for r in reasons):
            self.status.connection('Subscription rejected', 'Broker did not grant subscription')
            return
        self.status.connection('MQTT subscribed · D diagnostic adapter')
        self.ready.set()

    def _disconnect(self, client, userdata, flags, reason, properties):
        previous = self.status.snapshot()
        self.status.connection('Disconnected', previous.get('error'))
        self.ready.clear()

    def _message(self, client, userdata, message):
        try:
            result = self.store.ingest(message.payload, source=message.topic)
        except Exception as exc:
            # Never acknowledge before a successful C transaction.
            self.status.connection('Persistence failed', f'{type(exc).__name__}: message not acknowledged; restart/replay required')
            LOG.exception('D diagnostic persistence failed')
            client.disconnect()
            return
        event_time = None
        if result['status'] != 'rejected':
            event_time = json.loads(message.payload)['event_time']
        self.status.delivery(result, event_time)
        if message.qos:
            rc = client.ack(message.mid, message.qos)
            if rc != mqtt.MQTT_ERR_SUCCESS:
                self.status.connection('Acknowledgement failed', f'MQTT ACK rc={rc}')
        if result['status'] == 'rejected':
            LOG.warning('Rejected MQTT delivery: %s', result['error'])
        if self.on_delivery:
            self.on_delivery(result)

    def start(self):
        self.status.connection('Connecting')
        try:
            self.client.connect(self.config.get('host', '127.0.0.1'), int(self.config.get('port', 1883)), 60)
            self.client.loop_start()
        except OSError as exc:
            self.status.connection('Not connected', f'{type(exc).__name__}: broker unavailable')
            LOG.warning('D diagnostic broker unavailable: %s', type(exc).__name__)

    def stop(self):
        self.client.disconnect()
        self.client.loop_stop()

