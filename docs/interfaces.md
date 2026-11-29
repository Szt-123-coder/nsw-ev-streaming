# Member A event interface version 1

A supplies the four schema-v1 event types and Assignment 1 identity rule below. C implements storage/analytics, B implements the actual application subscriber, and D's Dash dashboard is integrated through `run_pipeline.py`. The seven-event sample and subsequent 30-event, two-station acceptance replay passed; see `final_verification.md` for current evidence and limits.

## Transport

Local example: MQTT 3.1.1, `127.0.0.1:1883`, topic `comp5339/assignment2/team-local/events/v1`, QoS 1, retain false. All events use one topic to preserve a single publication order. Credentials, if needed, come from `MQTT_USERNAME` and `MQTT_PASSWORD`; TLS is enabled in JSON config. The included local broker accepts anonymous connections only on loopback, so it works on one computer. For cross-computer integration the team must select a reachable broker and replace the example configuration.

QoS 1 may redeliver. B/C should deduplicate by `event_id`; an MQTT acknowledgement confirms broker acceptance, not successful database persistence. Replay into a fresh demo/database state, or deliberately choose a new stream policy with C; these IDs intentionally remain stable when replayed.

## Common JSON envelope

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | string | `1.0` |
| `event_id` | string | SHA-256 of the canonical complete event except ID and sequence |
| `sequence` | integer | One-based position within this particular full/demo stream |
| `event_type` | string | `price_update`, `session_start`, `meter`, `session_end` |
| `event_time` | string | ISO 8601 UTC with `+00:00` |
| `station_id` | string | Unchanged Assignment 1 station group ID |
| `connector_id` | integer or null | Positive, station-local connector ID; null for price |
| `session_id` | string or null | Generator session ID; null for price |
| `session_start_time` | string or null | UTC start time, carried in all session/meter events for tie ordering |
| `payload` | object | Event-specific fields below |

Use `(station_id, connector_id)` for occupancy and `session_id` for a charging curve. `event_time` is simulated business time; `sent_at_utc` in the publisher log is real wall-clock send time. Do not substitute arrival time for event time. Full streams and demo subsets have different sequence numbers but identical event IDs for identical events.

## Payloads

- `price_update`: `price_per_kwh`, `wholesale_per_kwh`, `currency` (`AUD`). These are numeric $/kWh. The first observation initializes the price; later messages appear only on changes.
- `session_start`: `vehicle_model`, `price_per_kwh`, `currency`. This is the session tariff fixed by the generator at session start; a later station price change does not change that session tariff. No future session outcome is disclosed at start.
- `meter`: `voltage_v`, `current_a`, `power_kw`, `energy_kwh`, `soc_pct`. Energy is cumulative within that session, not incremental; do not sum successive meter energy readings.
- `session_end`: `charge_minutes`, `energy_kwh`, `avg_kw`, `peak_kw`, `price_per_kwh`, `cost_aud`, `charge_end_time`, `currency`. Event time is unplug time; charge_end_time is when energy delivery stopped. Connector occupancy ends at unplug. Small energy differences from the last meter are expected because meter values have three decimal places, end values two, and the last sampling interval may be partial.

Original generated times are naive; the run explicitly interprets them on a fixed AEST/NEM model clock UTC+10, then converts to UTC. September 2026 avoids a Sydney daylight-saving transition. Generalising to other local-time simulation rules requires an explicit team decision.

## Equal timestamp order

Events are sorted by UTC event time. At the same time prices come first. Session events are then sorted by station, connector, session start time, and start -> meter -> end, with IDs as final tie breakers. This ensures the final meter of an older session precedes its end, and its end precedes a new session on the same connector. There is no global end-before-meter rule.

## Static station metadata

B/D load `data/prepared/station_metadata.csv` keyed by `station_id` for names, addresses, operators, plug types, coordinates, SA4, simulated connector count and maximum rating. This table carries all 431 selected DC groups. Missing original station names and missing augmented plug types remain blank. `stations_input.csv` uses address as a display-name fallback only for the generator; it does not rewrite source station names.

C uses the unchanged `data/assignment1/task4.duckdb` restored by `tools/restore_a1_inputs.py`; its original `core.charging_location.station_id` is the same key. The A1 source data, source limitations and modelling assumptions are preserved rather than silently corrected in A2. C's new `database/assignment2.duckdb` preserves all A1 tables and adds an `a2` schema.

## Shared sample and checks

- `data/events/demo_events.jsonl`: seven chronologically ordered events, two price observations and one complete session with three meter points. Real A1 station ID, synthetic session data.
- `data/events/message_examples.json`: one example of each of the four types, for field inspection (not itself the ordered event stream).
- `data/events/events.jsonl.gz`: all 45,311 events; standard gzip, one JSON object per decompressed line.
- `python run_generator.py validate`: full stream schema, identity, price changes, ordering and session-lifecycle checks.

B can decompress the gzip stream with Python's standard-library `gzip.open`. A's publisher reads compressed and uncompressed JSONL. Start the subscriber before publishing: retain=false deliberately provides no old event replay to late subscribers.


## Remaining shared integration decisions

| Decision | Coordinators | Current status |
|---|---|---|
| A1 station mapping | A, C | C verified all 431 DC IDs against A1; zero unmatched stations/events |
| JSON, UTC timestamps and tie ordering | A, B | B uses A v1 unchanged; verified with the actual MQTT sample |
| Shared broker and topic | A, B | Local example supplied; cross-computer endpoint pending |
| Live-state access | B, D | Integrated: run_pipeline.py calls D's run_dashboard(runtime); D reads runtime.store and maps runtime.health() to its status line |
| Database write and analytics interfaces | B, C, D | Shared EventStore integration verified with actual B/C/D replay |
| Dashboard framework and versions | B, D | Integrated: Dash 4.4.1, Dash Leaflet 1.1.3, Plotly 7.1.0 |
| Generation date and seed | All | A snapshot: 2026-09-14, one day, seed 5339; team confirms |

Integration order remains A to B, B to C/D, then C to D, followed by a clean-environment full-system run, screenshots, report and demo. A/C transport diagnostic subscribers are not B's application implementation.

## Member C implemented persistence/query API

`from ev_stream.storage import EventStore` (add repository `src` to import path).
Share one store instance between B/D threads in a single process; separate
processes need an application service, not concurrent DuckDB file access.

- B calls `store.ingest(message.payload, source=message.topic)` for each delivery.
  Result: `{event_id,status,error}`; status is accepted, duplicate or rejected.
  Each delivery is audited; unique valid events commit once. DB/IO exceptions
  propagate and must be logged/retried by B.
- D calls `metrics()`, `station_state()`, `active_sessions()`,
  `session_curve(session_id)`, `historical_usage()` and
  `history(station_id,start,end,limit=1000)`.
- Values include Decimal and aware UTC datetime; D handles display conversion.
  Completed historical energy sums session-end totals, never cumulative meters.
- For a live replay use a fresh DB path, e.g. `database/live_demo.duckdb`.
  The submitted `database/assignment2.duckdb` already contains the full offline
  stream, so replay there is deduplicated.

Full contract, method fields, deployment limits and commands:
`database/README.md`. C verified actual loopback MQTT-to-storage sample
delivery and full offline source equality; subsequent B/D acceptance is retained
in `validation/final_acceptance/` with separate automated/browser scopes.

## Member D dashboard factory

`from ev_stream.dashboard.app import create_app` accepts C's shared store,
`mode='live'` and an optional callable `status_provider`. B supplies real
connection/receipt status; without it, D reports status unavailable. The optional
`TransportStatus` adapter in `dashboard/model.py` implements connection and
delivery updates. D queries C's current/historical APIs; it does not write events
or compute another independent business-state cache. All B/D threads must share
one EventStore in one process. Start Dash without a debug reloader.

`run_dashboard.py --mode live` uses D's explicitly labelled diagnostic MQTT
adapter for isolated D checks. The official application uses B via `run_pipeline.py`.
The diagnostic seven-message live DB and published sequence are saved
separately from the complete offline import. See `src/ev_stream/dashboard/README.md`.

## Clarified replay and submission scope

The selected presentation replay is explicitly distinguished from the complete source; see `final_verification.md`. A single topic remains a valid design. B/D must verify visible updates with the chosen sequence and retain its actual subscriber database. Keep generator source rows, prepared full events and actual published subset clearly distinguished. If selecting a time window, document price/session bootstrap handling and preserve event IDs/times. Full-stream MQTT replay is optional.

## Member B implemented application API

`from ev_stream.subscriber import SubscriberRuntime, load_config`.
Construct one runtime with the shared EventStore and MQTT config; `start()` waits
for QoS-1 SUBACK, `stop()` joins the network thread before the store is closed.
`snapshot(station_id=None, include_unseen=False)` returns JSON-ready health,
global metrics, station details/prices, active sessions and curves keyed by session.
`session_curve(session_id)` also queries completed-session meters, and
`historical_usage(station_id=None)` returns C's historical aggregates.
health.revision counts accepted events in this runtime only; database state
survives restart. Manual ACK follows C's committed receipt. Persistent DB failure
is visible and stops processing without ACK; normal network failures reconnect.
Validation and business state are delegated to C's existing API, avoiding two
independent state implementations. Use one process for B and D. D's implemented
Dash hook shares `runtime.store` and adapts `runtime.health()`. Full details and commands:
`src/ev_stream/subscriber/README.md`.
