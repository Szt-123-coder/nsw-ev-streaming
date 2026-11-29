# Rubric evidence map

This table maps the final artifacts to the supplied Excellent descriptors. It
records implementation and verification evidence; it does not award or guarantee
the academic mark. Page numbers refer to the final nine-page PDF: one cover,
six main content pages and two optional appendix pages.

| Criterion and weight | Implementation and verifiable evidence | Report |
| --- | --- | --- |
| Data Generation / 10 | 431 A1 DC groups; 10,344 hourly prices, 5,138 sessions and 29,001 meters. Unchanged instructor generator, complete AEMO cache, generation manifest, fresh-environment byte reproduction, parameter rationale and two input-sensitivity runs. | pp. 2-3; Appendix A |
| MQTT Publishing / 15 | Four event types in source event-time order; unchanged-price filtering; one QoS-1 topic; real PUBACKs for all 45,311 events. Full publisher and accepted-receipt order match source. Independent measured minimum gap 0.100329 s. Publisher reconnect/resume fault tests are included. | p. 3; Appendix B |
| MQTT Subscription / 10 | Actual B SubscriberRuntime, strict decoding/validation through C, manual ACK after commit, duplicate/rejected-message audit and exact A1 station matching. The complete received database matches every source payload. | pp. 3-4; Appendix B |
| Dashboard and Dynamic Visualisation / 20 | Dynamic A1 markers, detailed popup, current occupancy, stored historical totals and live session curve. Actual full-scale browser evidence retains the same popup from 1 to 6 to 8 meter points and completion; reopening and map zoom are checked. | pp. 5-6; Appendix B |
| Event Storage and Data Integration / 20 | DuckDB a2 schema, event PK, metadata FK, typed values, transactions, audit receipts, views and query indexes. All 5,138 totals and 12 inherited A1 tables are checked independently; no unmatched station/event. | pp. 4-5; Appendix B |
| Report Structure and Quality / 15 | All required sections, architecture/schema figures, genuine dashboard evidence, design rationale, challenges, limitations, references and preserved team contributions. Main content remains six pages. | Entire report |
| Code Quality and Documentation / 10 | Modular src/ev_stream package, launchers, complete README and fixed requirements. A newly installed environment passes 72 tests. Clean ZIP CRC, all packaged hashes, protected original data and final extracted-ZIP execution are checked. | README; tests; outer VERIFICATION.json |

Start with `final_verification.md` for exact current/historical/diagnostic scopes,
`model_justification.md` for generation rationale, and `../database/schema.sql`
for DDL. The actual complete received database is
`../database/full_stream_final_20261101.duckdb`; it is distinct from the original
offline analytical database. The local broker's offline-delivery limitation and
inherited A1 spatial/identity limitations remain explicit.
