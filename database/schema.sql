-- Apply to a COPY of the original A1 database, using DuckDB 1.4.3.
-- All A1 core, staging and qa tables remain unchanged.
CREATE SCHEMA IF NOT EXISTS a2;
CREATE TABLE IF NOT EXISTS a2.provenance (
    key VARCHAR PRIMARY KEY, value VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS a2.station_metadata (
    station_id VARCHAR PRIMARY KEY, name VARCHAR, address VARCHAR,
    operator VARCHAR, plug_types VARCHAR, latitude DOUBLE, longitude DOUBLE,
    sa4_code VARCHAR, sa4_name VARCHAR, connectors INTEGER, max_kw DOUBLE,
    site_type VARCHAR
);
CREATE TABLE IF NOT EXISTS a2.events (
    event_id VARCHAR PRIMARY KEY,
    schema_version VARCHAR NOT NULL CHECK (schema_version = '1.0'),
    sequence BIGINT NOT NULL,
    event_type VARCHAR NOT NULL CHECK (event_type IN ('price_update','session_start','meter','session_end')),
    event_time TIMESTAMPTZ NOT NULL,
    station_id VARCHAR NOT NULL REFERENCES a2.station_metadata(station_id),
    connector_id INTEGER, session_id VARCHAR, session_start_time TIMESTAMPTZ,
    price_per_kwh DECIMAL(12,6), wholesale_per_kwh DECIMAL(12,6),
    vehicle_model VARCHAR, voltage_v DOUBLE, current_a DOUBLE, power_kw DOUBLE,
    energy_kwh DECIMAL(18,6), soc_pct DOUBLE, charge_minutes DOUBLE,
    avg_kw DOUBLE, peak_kw DOUBLE, cost_aud DECIMAL(18,6),
    charge_end_time TIMESTAMPTZ, currency VARCHAR,
    raw_event JSON NOT NULL,
    CHECK ((event_type = 'price_update' AND connector_id IS NULL AND session_id IS NULL
            AND session_start_time IS NULL) OR
           (event_type <> 'price_update' AND connector_id > 0 AND session_id IS NOT NULL
            AND session_start_time IS NOT NULL))
);
CREATE SEQUENCE IF NOT EXISTS a2.receipt_sequence START 1;
-- Every call is recorded, including duplicate deliveries and rejected messages.
CREATE TABLE IF NOT EXISTS a2.receipts (
    receipt_id BIGINT PRIMARY KEY DEFAULT nextval('a2.receipt_sequence'),
    received_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    source VARCHAR NOT NULL, event_id VARCHAR,
    status VARCHAR NOT NULL CHECK (status IN ('accepted','duplicate','rejected')),
    error VARCHAR, raw_message VARCHAR NOT NULL
);
CREATE INDEX IF NOT EXISTS events_station_time ON a2.events(station_id, event_time);
CREATE INDEX IF NOT EXISTS events_session_time ON a2.events(session_id, event_time);

CREATE OR REPLACE VIEW a2.stations AS
SELECT l.station_id, l.station_name AS name, l.station_address AS address,
       o.operator_name AS operator, m.plug_types, l.latitude, l.longitude,
       l.charger_type, l.sa4_code, m.sa4_name, m.connectors, m.max_kw, m.site_type
FROM core.charging_location l JOIN core.operator o USING (operator_id)
JOIN a2.station_metadata m USING (station_id);

-- Event time wins over arrival order. Event ID makes equal-time ties deterministic.
CREATE OR REPLACE VIEW a2.latest_prices AS
SELECT station_id, event_time, price_per_kwh, wholesale_per_kwh, currency
FROM a2.events WHERE event_type = 'price_update'
QUALIFY row_number() OVER (PARTITION BY station_id ORDER BY event_time DESC, event_id DESC) = 1;

CREATE OR REPLACE VIEW a2.sessions AS
SELECT session_id, station_id, connector_id, session_start_time,
       min(event_time) FILTER (WHERE event_type='session_start') AS start_time,
       max(event_time) FILTER (WHERE event_type='session_end') AS end_time,
       arg_min(vehicle_model, event_time) FILTER (WHERE event_type='session_start') AS vehicle_model,
       arg_min(price_per_kwh, event_time) FILTER (WHERE event_type='session_start') AS price_per_kwh,
       arg_max(energy_kwh, struct_pack(t := event_time, id := event_id))
           FILTER (WHERE event_type='session_end') AS final_energy_kwh,
       arg_max(cost_aud, struct_pack(t := event_time, id := event_id))
           FILTER (WHERE event_type='session_end') AS cost_aud,
       max(charge_minutes) FILTER (WHERE event_type='session_end') AS charge_minutes,
       max(charge_end_time) FILTER (WHERE event_type='session_end') AS charge_end_time,
       max(event_time) FILTER (WHERE event_type='meter') AS last_meter_time,
       arg_max(energy_kwh, struct_pack(t := event_time, id := event_id))
           FILTER (WHERE event_type='meter') AS meter_energy_kwh,
       arg_max(soc_pct, struct_pack(t := event_time, id := event_id))
           FILTER (WHERE event_type='meter') AS soc_pct,
       arg_max(power_kw, struct_pack(t := event_time, id := event_id))
           FILTER (WHERE event_type='meter') AS power_kw,
       count(*) FILTER (WHERE event_type='meter') AS meter_count
FROM a2.events WHERE session_id IS NOT NULL
GROUP BY session_id, station_id, connector_id, session_start_time;

CREATE OR REPLACE VIEW a2.active_sessions AS
SELECT * FROM a2.sessions WHERE start_time IS NOT NULL AND end_time IS NULL;

CREATE OR REPLACE VIEW a2.station_history AS
SELECT station_id, count(*) AS completed_sessions,
       sum(final_energy_kwh) AS total_energy_kwh, sum(cost_aud) AS total_cost_aud,
       avg(charge_minutes) AS avg_charge_minutes
FROM a2.sessions WHERE start_time IS NOT NULL AND end_time IS NOT NULL GROUP BY station_id;

-- UTC completion day: energy is the final session total, never a sum of meter readings.
CREATE OR REPLACE VIEW a2.daily_usage AS
SELECT CAST(end_time AT TIME ZONE 'UTC' AS DATE) AS day_utc, station_id,
       count(*) AS completed_sessions, sum(final_energy_kwh) AS total_energy_kwh,
       sum(cost_aud) AS total_cost_aud
FROM a2.sessions WHERE start_time IS NOT NULL AND end_time IS NOT NULL GROUP BY 1,2;

CREATE OR REPLACE VIEW a2.metrics AS
SELECT (SELECT count(*) FROM a2.events) AS stored_events,
       (SELECT count(*) FROM a2.active_sessions) AS active_sessions,
       count(*) AS completed_sessions,
       coalesce(sum(final_energy_kwh),0) AS total_energy_kwh,
       coalesce(sum(cost_aud),0) AS total_cost_aud
FROM a2.sessions WHERE start_time IS NOT NULL AND end_time IS NOT NULL;

CREATE OR REPLACE VIEW a2.station_state AS
SELECT s.*, p.price_per_kwh, p.event_time AS price_time,
       coalesce(a.active_sessions,0) AS active_sessions,
       coalesce(h.completed_sessions,0) AS completed_sessions,
       coalesce(h.total_energy_kwh,0) AS total_energy_kwh
FROM a2.stations s LEFT JOIN a2.latest_prices p USING (station_id)
LEFT JOIN (SELECT station_id, count(*) AS active_sessions FROM a2.active_sessions GROUP BY station_id) a USING (station_id)
LEFT JOIN a2.station_history h USING (station_id);
