# Final verification and exact evidence scope

The final application passed 72 tests in a new macOS virtual environment
installed from `requirements-local.txt`. An independent rebuild in that same
new environment reproduced ten prepared/generated/event artifacts byte-for-byte.

The final complete MQTT replay published and received all 45,311 events for
431 stations. It used the actual A publisher, real local MQTT broker, B
SubscriberRuntime, C EventStore and D dashboard. It began with a fresh destination,
used no offline event import, and had no subscriber restarts. The first-to-last
send duration was 78.60 minutes; the measured minimum send interval was
0.100329458 seconds.

Independent read-only checks compared every received JSON envelope and payload,
the entire first-accepted receipt order, each of 5,138 session energy/cost totals,
all event-type counts, A1 table definitions/row hashes, station links and publisher
timing. Energy is 129,668.43 kWh and cost is AUD 88,797.80. All checks passed.

## Current evidence

| Check | Artifact |
| --- | --- |
| Final complete real MQTT run | `validation/full_stream_final_20261101/summary.json` |
| Actual received full database | `database/full_stream_final_20261101.duckdb` |
| Publisher order, timings and PUBACKs | `validation/full_stream_final_20261101/publisher/` |
| B's final state and continuous application log | `validation/full_stream_final_20261101/final_snapshot.json`, `subscriber.log` |
| Exact-source final test run | `validation/full_stream_final_20261101/tests.txt` (72 tests) |
| Fresh environment packages | `validation/full_stream_final_20261101/clean_environment_packages.txt` |
| Fresh-environment byte reproduction | `validation/clean_environment_regeneration_20261101/summary.json` |
| Actual full-scale browser behavior | `validation/full_stream_final_20261101/browser_review.json` and `docs/screenshots/final-full-*.png` |
| Separate 431-station bounded MQTT check | `validation/final_scale_check_20261101/summary.json`, `database/final_scale_check_20261101.duckdb` (459 events) |
| Generation assumptions and sensitivity | `docs/model_justification.md`, `validation/model_justification_20261101/` |

The browser record shows the same popup curve growing from
1 to 6 points, retaining
8 points after completion. The popup remains open;
close/reopen and map zoom are separately recorded; independent-connector selection
is covered by automated tests. This
is actual browser evidence during real MQTT delivery, not HTTP callback testing
or direct fixture injection.

## Rechecking the submitted artifacts

```text
python tools/restore_a1_inputs.py
python -m unittest discover -s tests -v
python tools/verify_full_stream.py --db database/full_stream_final_20261101.duckdb --run validation/full_stream_final_20261101 --output validation/rechecked_full_stream.json
```

Use a fresh output JSON filename. Close any dashboard holding this database
before read-only verification. The verifier does not populate or modify it.
For a new publication, use README's three-terminal procedure with a fresh
database and log directory; choose the full `data/events/events.jsonl.gz` and
an interval of at least 0.1 seconds. All source events and generated CSVs remain
available; the faster 153-event presentation remains useful for the tutor demo.

## Historical and diagnostic evidence

Original Windows/macOS results, the 153-event presentation, 30-event acceptance,
publisher recovery tests and earlier popup tests retain their original counts,
hashes and scopes. `database/assignment2.duckdb` remains the original offline
import, not an MQTT received database. Older records are not relabelled as final
browser checks of the revised implementation.

The development reload diagnostic under `validation/full_mqtt_20261101/` is
explicitly not a complete-run pass: 14,560 broker acknowledgements corresponded
to 14,467 stored events after four subscriber reloads. Its 93 missing deliveries
expose the local broker's offline-delivery limitation. The final uninterrupted
run uses a separate topic, client ID and database; it does not conceal or reuse
that partial data. The diagnostic partial database and duplicate development
run artifacts are retained locally outside the clean ZIP.

The ready-subscriber result does not guarantee durable offline queuing,
exactly-once delivery, all failure recovery or a multi-computer deployment.
Keep B running while publishing; finish/stop A before stopping B. A1 source
coordinates, IDs and labels are inherited, including documented source anomalies.
