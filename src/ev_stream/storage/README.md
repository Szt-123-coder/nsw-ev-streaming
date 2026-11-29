# Member C storage

Public API: `from ev_stream.storage import EventStore`.
Implementation: `store.py`; DDL: `database/schema.sql`.
See `database/README.md` for commands, integration, semantics and limits.

The default `database/assignment2.duckdb` contains A1 and the full offline-imported
stream. Use a new database path for live replay, otherwise IDs are deduplicated.
