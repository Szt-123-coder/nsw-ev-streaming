-- Run against database/assignment2.duckdb. All timestamps are UTC.
SELECT * FROM a2.metrics;
SELECT * FROM a2.active_sessions ORDER BY start_time, session_id;
SELECT * FROM a2.station_state ORDER BY station_id;
SELECT * FROM a2.daily_usage ORDER BY day_utc, station_id;
SELECT status, count(*) AS deliveries FROM a2.receipts GROUP BY status;

-- Replace the literal station ID with an actual a2.stations ID.
SELECT event_time,event_type,session_id,energy_kwh FROM a2.events
WHERE station_id = 'st_1f7eb9b1b640f99aedd54838'
  AND event_time >= TIMESTAMPTZ '2026-09-13 14:00:00+00'
  AND event_time < TIMESTAMPTZ '2026-09-15 14:00:00+00'
ORDER BY event_time,sequence,event_id;

-- Parameterized versions are provided by EventStore.history/session_curve.
SELECT event_time,energy_kwh,soc_pct,power_kw FROM a2.events
WHERE session_id = 'st_1f7eb9b1b640f99aedd54838-2-202609140024'
  AND event_type='meter' ORDER BY event_time,event_id;
