# Application verification

Restore A1 inputs, then run `python -m unittest discover -s tests -v` from the
project root. The final suite contains 72 tests: 19 generation/publishing, 11
subscription, 12 storage, 22 dashboard, 4 presentation-fixture and 4 actual-broker
publisher-recovery tests. requirements-local.txt supplies the optional broker.

The tests cover event identity/order, changed-price filtering, minimum pacing,
source lifecycle checks, manual acknowledgement after commit, malformed and
duplicate messages, independent connectors, transaction rollback, late events,
restart state, live marker rendering, popup completion retention, browser-local
render caches, append-only updates and publisher recovery/resume.

Unit/HTTP tests do not replace a browser run or a complete MQTT replay. Exact
final evidence and read-only recheck commands are in docs/final_verification.md.
