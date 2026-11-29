# Member B application subscriber

Implemented in `runtime.py`: MQTT subscription, reconnect/resubscribe, validation
through C's audited ingest API, bounded DB retry and ACK after commit, plus a
JSON-ready live-state interface for D. No new runtime dependency is required.

Launch from root: `python run_pipeline.py`.
Full setup, interface and limits: `src/ev_stream/subscriber/README.md`.
Real MQTT verification: `python tools/member_b_mqtt_check.py`.
