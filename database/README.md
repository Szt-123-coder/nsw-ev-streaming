# Member C database deliverables

- `assignment2.duckdb`: all original A1 tables plus 45,311 synthetic events imported offline.
- `schema.sql`: A2 DDL, keys, indexes and analytics views; apply to a copy of A1.
- `analytics.sql`: example current, historical, station and curve queries.

```powershell
python tools/restore_a1_inputs.py
python -m pip install -r requirements.txt
python run_storage.py summary
python tools/validate_member_c.py
```

Rebuild into a new file using `python run_storage.py --db database/rebuilt.duckdb load`.
For B/D's live run create an empty event store using
`python run_storage.py --db database/live_demo.duckdb init`.
Existing files are never reset or overwritten. Close the writer before copying
the database or opening it in another process. Do not submit `.wal` files.
See `database/schema.sql`, `database/analytics.sql` and `docs/interfaces.md` for schema, queries and the event contract.

## Slim repository profile

The three formal databases omit ABS region boundaries; station coordinates,
region identifiers/names, events, receipts, constraints, views and indexes remain.
The A1 restore manifest matches the slim source snapshot. Original full copies
and historical demo databases are retained locally under Git-ignored
`local_backups/`. See `../SLIM_DATABASE_PROFILE.md` for exact changes and source
provenance. Historical evidence describes the original runs before packaging.
