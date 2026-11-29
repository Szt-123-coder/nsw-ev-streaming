# Member A publisher

`publish.py` validates and replays a complete ordered JSONL or gzip JSONL stream. It uses Paho MQTT 3.1.1, QoS 1 acknowledgements, no retained events and a monotonic-clock minimum interval of 0.1 seconds (default 0.11). It logs actual sends/acknowledgements and fails on connection or acknowledgement errors.

Use `python run_generator.py publish --logdir validation/new_run` from the repository root. Start the subscriber first and agree on `config/mqtt.example.json` with B. See the handoff and interface docs; QoS 1 does not guarantee exactly-once database processing.


## Recovery

The network loop reconnects automatically (1-8 second backoff). Only one event
is outstanding and the next event waits for its PUBACK. Per-event recovery is
bounded by `reconnect_timeout_seconds` (default 60). Connection refusal is
reported as an error instead of retried indefinitely.

The log directory contains an atomic `publish_checkpoint.json`, bound to the
source file SHA-256, host, port, topic, QoS and TLS settings. After interruption,
pass `--resume` with the same inputs and log directory. The cursor advances only
after PUBACK; a crash before cursor persistence can redeliver that event.
Keep the subscriber database for event-ID deduplication. Use a new directory
for a new replay. See the root README for the recovery command and limitations.

`tests/test_publisher_recovery.py` uses a real local broker and a TCP proxy to
lose a PUBACK, force reconnection, and verify ordered completion. It also tests
recovery timeout, process termination, cursor resume and input mismatch rejection.
Install `requirements-local.txt` to run these optional transport tests.
