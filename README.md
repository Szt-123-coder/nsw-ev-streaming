# COMP5339 Assignment 2: EV Charging Data Streaming and Analysis

Group: TUT10-AssignmentGroup-03 (Jason Yang, Ge Gao, Wenxuan Zhao, Zetong Sha)

A simulated real-time pipeline for 431 NSW DC charging station groups from
Assignment 1 (A1). Synthetic prices and charging sessions are generated with the
instructor's generator, published as ordered JSON events over MQTT, stored in
DuckDB next to the A1 tables, and shown on a live map dashboard.

| Module | Owner | What it does |
| --- | --- | --- |
| A: generation and publishing | Ge Gao | Builds generator input from A1, runs the generator, prepares ordered events, publishes them over MQTT |
| B: subscription and processing | Jason Yang | QoS-1 MQTT subscriber; stores every delivery through C; exposes live state and the app launcher |
| C: storage and analytics | Wenxuan Zhao | DuckDB `a2` schema added to the A1 database; idempotent storage; current and historical metrics |
| D: dashboard | Zetong Sha | Dash map with markers added on arrival, popups, live charging curves and metrics |

## Database packaging profile

> GitHub copy: the two large validation databases (`database/full_stream_final_20261101.duckdb`, `database/final_scale_check_20261101.duckdb`) are excluded by `.gitignore` and are not in this repository. Their run logs and summaries remain under `validation/`.

The repository and final slim submission omit Assignment 1 ABS region boundary
coordinates. Station IDs, point geometry, latitude/longitude, region IDs/names,
other A1 attributes and all A2 event data remain. The compressed A1 source and
three formal A2 databases share the same profile. See `SLIM_DATABASE_PROFILE.md`
for the exact omissions and provenance hashes.

Local originals and historical demo/validation databases are archived under
`local_backups/`, which is ignored by Git and is not submitted. `database/`
keeps the full offline database, the actual 153-event presentation database and
the 30-event acceptance database. New demo/validation databases are ignored by
Git; use a fresh path for each new demo.

## 1. Project structure

```
run_pipeline.py          Main app: B subscriber + C store + D dashboard in one process
run_generator.py         A: prepare / generate / events / validate / publish
run_storage.py           C: database summary and offline import
run_dashboard.py         D: offline inspection of a database (no MQTT)
requirements.txt         Runtime packages
requirements-local.txt   Runtime packages + optional local MQTT broker
config/                  MQTT settings (mqtt.example.json)
src/ev_stream/
  generation/            A: generator input, event building and validation
  publisher/             A: paced MQTT publisher
  subscriber/            B: SubscriberRuntime
  storage/               C: EventStore (DuckDB)
  dashboard/             D: Dash app, presentation rules, CSS
database/                schema.sql (DDL), analytics.sql, DuckDB databases
data/
  assignment1/           A1 snapshots (task4.duckdb restored by a script)
  prepared/              Generator input stations and station metadata
  generated/             Generator output CSVs and manifest
  events/                Prepared event streams and replay subsets
  source_assets/         Compressed A1 database, AEMO CSV, hashes
vendor/dataset_generator/  Instructor generator, unchanged
tools/                   Local broker, A1 restore, acceptance and replay tools
tests/                   Unit and integration tests (72)
```

## 2. Setup

Python 3.11 or newer (tested on Python 3.13, Windows and Linux).

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-local.txt
.\.venv\Scripts\python.exe tools/restore_a1_inputs.py
```

On macOS or Linux use `.venv/bin/python` instead of `.\.venv\Scripts\python.exe`.
`tools/restore_a1_inputs.py` recreates `data/assignment1/task4.duckdb` and the AEMO cache
from `data/source_assets/` and checks their SHA-256 hashes. Use `requirements.txt`
alone when connecting to an existing broker; `requirements-local.txt` adds the
optional loopback broker (aMQTT). The map background needs internet access for
OpenStreetMap tiles.

## 3. Running

### Live demo (recommended)

Three terminals from the project root. Open the page before publishing.

```powershell
# 1. Local MQTT broker (loopback only)
.\.venv\Scripts\python.exe tools/local_broker.py

# 2. B + C + D in one process. Use a NEW --db path; wait for "Subscriber ready".
.\.venv\Scripts\python.exe run_pipeline.py --db database/presentation_demo_2.duckdb --dashboard ev_stream.dashboard.app:run_dashboard --output runs/presentation_demo_2_snapshot.json

# 3. Open http://127.0.0.1:8050/ , then publish. Use a NEW --logdir.
.\.venv\Scripts\python.exe run_generator.py publish --events data/events/presentation_events.jsonl --logdir runs/presentation_demo_2_publish --interval 0.8
```

The presentation replay (153 events, 16 stations, 17 sessions) takes about two
minutes. Markers appear as stations receive their first event; click an active
(amber) station to see its live charging curve in the popup.

For a smaller check use `--events data/events/acceptance_events.jsonl --interval 3`
(30 events, 2 stations, 3 sessions).

### Publisher recovery and resume

The publisher automatically reconnects with a 1-8 second backoff and keeps its
single unacknowledged QoS-1 message pending. It waits up to 60 seconds per event
for connection recovery and broker acknowledgement. Set
`reconnect_timeout_seconds` in the MQTT config to change that deadline.

After every PUBACK, `publish_checkpoint.json` is atomically saved in the log
directory. If the process is stopped or the recovery deadline expires, restart
with the same event file, broker/topic configuration and log directory, adding
`--resume`:

```powershell
.\.venv\Scripts\python.exe run_generator.py publish --events data/events/presentation_events.jsonl --logdir runs/presentation_demo_2_publish --interval 0.8 --resume
```

Keep the subscriber running, or restart it with the SAME live database and wait
for subscription readiness before resuming. A broker acknowledgement does not
prove that an offline subscriber received an event. An uncertain event may be
sent again after interruption; storage deduplicates by `event_id`. This provides
at-least-once recovery, not exactly-once transport. Do not run two publishers
against the same log directory. The existing-run protection remains in place
unless `--resume` is explicitly supplied.

### Offline inspection

```powershell
.\.venv\Scripts\python.exe run_dashboard.py --mode offline
```

Opens C's full offline database (`database/assignment2.duckdb`, all 45,311 events).

### Regenerate data (A)

```powershell
.\.venv\Scripts\python.exe run_generator.py prepare
.\.venv\Scripts\python.exe run_generator.py generate --start 2026-09-14 --days 1 --seed 5339 --meter-every 5
.\.venv\Scripts\python.exe run_generator.py events
.\.venv\Scripts\python.exe run_generator.py validate
```

### Tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

### Things to know

- Reusing a populated `--db` shows no new changes: event IDs deduplicate. Pick a new path each run.
- Stop terminal 2 with Ctrl-C, not by closing the window, so the database closes cleanly and `--output` is written.
- Start the broker before terminal 2; the subscriber stops if it cannot subscribe within 10 seconds.
- Do not open the same DuckDB file from a second process while the app runs.

## 4. Assumptions

- One simulated day, 14 September 2026, seed 5339, meter readings every 5 minutes. This meets the instructor's revised target (Ed post #194): at least 10,000 hourly prices and about 4,000 sessions.
- Generator times are read on a fixed AEST (UTC+10) model clock and converted to UTC.
- Only the 431 A1 DC station groups are used, with unchanged A1 station IDs.
- Each site uses its maximum observed plug count and DC rating; all its connectors share that rating.
- Sydney-prefixed SA4 regions are treated as urban, others as regional (a demand heuristic).
- Only real price changes are published; a return to an earlier price counts as a change.
- All event types use one MQTT topic to keep one total order; publishing waits at least 0.1 seconds between messages (default 0.11).
- The dashboard replays selected complete sessions from 09:00 to 13:00 AEST with each station's last known price as initialisation. This is not all traffic in that window; no events are invented.
- Missing A1 station names are shown as a labelled synthetic title (operator + short address); missing plug types stay "Not available".
- Prices and usage are synthetic, not real operator data.

## 5. Outputs and data files

| Purpose | Location |
| --- | --- |
| Generator input stations | `data/prepared/stations_input.csv` |
| Generator output CSVs | `data/generated/stations.csv`, `prices_hourly.csv`, `sessions.csv`, `session_metering.csv`, `generation_manifest.json` |
| Full prepared event stream (45,311 events) | `data/events/events.jsonl.gz` |
| Events published in the presentation run | `data/events/presentation_events.jsonl` (selection: `presentation_manifest.json`) |
| Subscriber-side database used by the dashboard | `database/presentation_live_fixed.duckdb` |
| DDL | `database/schema.sql` |
| Full offline analytical database | `database/assignment2.duckdb` (A1 tables + all 45,311 events imported offline; not a full MQTT replay) |
| Smaller acceptance run | `data/events/acceptance_events.jsonl`, `database/live_acceptance.duckdb` |

## Reproducibility scope

The instructor script and demo text fixtures use pinned LF bytes. Independent Windows and macOS rebuilds matched ten selected artifacts
byte-for-byte. The earlier macOS check used an existing matching environment. A subsequent
fresh virtual environment was installed from requirements-local.txt, passed all
72 tests and reproduced the same ten files byte-for-byte. See `docs/reproducibility_final.md`
and `validation/reproducibility_final_20261101/summary.json`. Historical logs
retain the hashes of their original inputs.

## Final verification index

See `docs/final_verification.md` for the 72-test suite, the final complete
45,311-event actual MQTT replay, independent payload/order/session comparisons,
clean-environment reproduction and actual 431-station browser evidence. The member handoffs
describe the integrated final implementation. Reports remain separate deliverables.


## Final complete MQTT evidence on 1 November 2026

`database/full_stream_final_20261101.duckdb` is the actual received database from
the complete uninterrupted 45,311-event run. It began with A1 tables and no A2
events; the actual B subscriber received every event over MQTT. This is separate
from the retained original offline analytical database. Open the received data:

```text
python run_dashboard.py --mode offline --db database/full_stream_final_20261101.duckdb
```

The final browser check uses the complete running stream and all 431 station
markers. Its selected popup stays open, its curve grows and then retains the
completed session. New marker children are appended with Dash partial updates;
unchanged properties are cached per browser. The selected popup is an independent
layer, so changing marker styles cannot replace it.

Detailed model parameters, baseline checks and two sensitivity runs are in
`docs/model_justification.md`. They explain the uncertainty in site ratings and
the urban proxy; they do not claim the synthetic data is observed network use.

Stop or finish the publisher BEFORE stopping/reloading the subscriber. The
included local broker is not a durable event archive, and PUBACK alone does not
prove an offline subscriber received a message. An earlier development reload
diagnostic is explicitly excluded from complete-run evidence. If a subscriber
was offline, use a fresh database and replay the source; do not assume --resume
will reconstruct deliveries already acknowledged by the broker.

The exact final received database, publisher log, all 5,138 session totals and
receipt order can be rechecked without importing events. Restore A1 first and
use a new output filename:

```text
python tools/verify_full_stream.py --db database/full_stream_final_20261101.duckdb --run validation/full_stream_final_20261101 --output validation/rechecked_full_stream.json
```

The report is a separate submission item.
