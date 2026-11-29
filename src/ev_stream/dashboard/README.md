# Member D dashboard and visualisation

The integrated dashboard uses B's real SubscriberRuntime and C's one shared
EventStore in one process. It reads committed business state; it never writes
events or maintains a second cache of energy/occupancy. A per-browser render
cache only avoids resending unchanged presentation properties.

Live mode starts with no markers. First received events add the corresponding
A1 stations. Dash partial updates append new marker children and update changed
styles without hundreds of wildcard outputs. An independently mounted selected
popup remains open while markers change. It displays source details, current
price/occupancy, stored history and a live cumulative-energy curve; a completed
selected session remains visible. Closing and clicking again reopens it.

`app.py` defines the layout, marker/popup rendering, callbacks and
`run_dashboard(runtime)` hook. `model.py` retains display/session-selection rules;
`assets/dashboard.css` retains the original styling. `demo_transport.py` is a
historical standalone diagnostic, not the official B subscriber.

Start the broker, then README's `run_pipeline.py --dashboard
ev_stream.dashboard.app:run_dashboard` with a fresh database, then the publisher.
Wait for subscriber readiness. Finish/stop publishing before stopping B with
Ctrl-C. Map tiles need internet; station geometry and business state are local.

The full suite has 72 tests: 19 A, 11 B, 12 C, 22 D, 4 presentation and 4
publisher-recovery tests. D checks include real Dash HTTP protocols, append-only
marker updates, isolated browser render caches, independent popup curves,
completion retention, re-opening and query-failure display preservation.

Current actual browser/MQTT evidence is indexed in `docs/final_verification.md`.
The complete received database is `database/full_stream_final_20261101.duckdb`.
Older 153-event, 30-event and direct-ingestion screenshots retain their historical
scope. A1 locations and labels are inherited; optional filters are not assessed.
