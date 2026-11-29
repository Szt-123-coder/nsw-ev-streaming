"""Read-only acceptance checks against source events, source sessions and original A1."""

import argparse
import csv
import json
import statistics
import sys
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from ev_stream.generation.common import read_events
from ev_stream.storage.store import DEFAULT_DB, sha256


def verify(path, output):
    output.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(path), read_only=True) as con, duckdb.connect(
        str(ROOT / "data/assignment1/task4.duckdb"), read_only=True
    ) as original:
        con.execute("SET TimeZone='UTC'")
        expected = {
            e["event_id"]: e for e in read_events(ROOT / "data/events/events.jsonl.gz")
        }
        actual = {
            eid: json.loads(raw)
            for eid, raw in con.execute(
                "SELECT event_id,raw_event FROM a2.events"
            ).fetchall()
        }
        assert (
            actual == expected
        ), "Stored event envelopes or payloads differ from source"
        with (ROOT / "data/generated/sessions.csv").open(
            encoding="utf-8-sig", newline=""
        ) as f:
            sessions = list(csv.DictReader(f))
        energy = sum((Decimal(s["energy_kwh"]) for s in sessions), Decimal(0))
        cost = sum((Decimal(s["cost_aud"]) for s in sessions), Decimal(0))
        metrics = dict(
            zip(
                [d[0] for d in con.execute("SELECT * FROM a2.metrics").description],
                con.fetchone(),
            )
        )
        assert metrics["stored_events"] == len(expected)
        assert metrics["completed_sessions"] == len(sessions)
        assert metrics["active_sessions"] == 0
        assert metrics["total_energy_kwh"] == energy
        assert metrics["total_cost_aud"] == cost
        actual_sessions = {
            sid: (e, c)
            for sid, e, c in con.execute("""SELECT session_id,final_energy_kwh,cost_aud
            FROM a2.sessions WHERE end_time IS NOT NULL""").fetchall()
        }
        assert actual_sessions == {
            s["session_id"]: (Decimal(s["energy_kwh"]), Decimal(s["cost_aud"]))
            for s in sessions
        }
        provenance = dict(con.execute("SELECT key,value FROM a2.provenance").fetchall())
        assert provenance["a1_sha256"] == sha256(ROOT / "data/assignment1/task4.duckdb")
        tables = original.execute(
            """SELECT table_schema,table_name FROM information_schema.tables
            WHERE table_type='BASE TABLE' ORDER BY 1,2"""
        ).fetchall()
        preserved = []
        for schema, table in tables:
            name = f'"{schema}"."{table}"'
            columns = original.execute(f"DESCRIBE {name}").fetchall()
            assert con.execute(f"DESCRIBE {name}").fetchall() == columns
            identifiers = ",".join('"' + r[0].replace('"', '""') + '"' for r in columns)
            sql = f"SELECT count(*), bit_xor(hash({identifiers})) FROM {name}"
            old, new = original.execute(sql).fetchone(), con.execute(sql).fetchone()
            assert old == new, f"A1 table changed: {name}"
            preserved.append(
                dict(table=schema + "." + table, rows=old[0], row_hash_xor=str(old[1]))
            )
        assert (
            con.execute(
                """SELECT count(*) FROM a2.events e LEFT JOIN core.charging_location l
            USING (station_id) WHERE l.station_id IS NULL"""
            ).fetchone()[0]
            == 0
        )
        assert (
            con.execute(
                """SELECT count(*) FROM a2.station_metadata m LEFT JOIN core.charging_location l
            USING (station_id) WHERE l.station_id IS NULL"""
            ).fetchone()[0]
            == 0
        )
        assert (
            con.execute(
                """SELECT count(*) FROM (
            SELECT energy_kwh, lag(energy_kwh) OVER (PARTITION BY session_id ORDER BY event_time,event_id) prev
            FROM a2.events WHERE event_type='meter') WHERE energy_kwh<prev"""
            ).fetchone()[0]
            == 0
        )
        assert con.execute("""SELECT count(*) FROM (
            SELECT start_time, max(end_time) OVER (PARTITION BY station_id,connector_id
                ORDER BY start_time,session_id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) prior_end
            FROM a2.sessions) WHERE start_time<prior_end""").fetchone()[0] == 0
        assert (
            con.execute(
                """SELECT count(*) FROM a2.sessions
            WHERE final_energy_kwh+0.011 < meter_energy_kwh OR start_time IS NULL"""
            ).fetchone()[0]
            == 0
        )
        station = sessions[0]["station_id"]
        sid = sessions[0]["session_id"]
        queries = {
            "current_and_historical_metrics": ("SELECT * FROM a2.metrics", []),
            "station_event_history": (
                "SELECT event_id,event_time,event_type FROM a2.events WHERE station_id=? AND event_time>=?::TIMESTAMPTZ AND event_time<?::TIMESTAMPTZ ORDER BY event_time LIMIT 1000",
                [station, "2026-09-13T14:00:00+00:00", "2026-09-15T14:00:00+00:00"],
            ),
            "session_curve": (
                "SELECT event_time,energy_kwh,soc_pct FROM a2.events WHERE session_id=? AND event_type='meter' ORDER BY event_time",
                [sid],
            ),
            "map_station_state": (
                "SELECT * FROM a2.station_state ORDER BY station_id",
                [],
            ),
        }
        timings = {}
        plans = []
        for name, (sql, params) in queries.items():
            measured = []
            for _ in range(5):
                begin = time.perf_counter()
                rows = con.execute(sql, params).fetchall()
                measured.append((time.perf_counter() - begin) * 1000)
            timings[name] = dict(
                median_ms=round(statistics.median(measured), 3),
                returned_rows=len(rows),
                samples=5,
            )
            plans.append(
                name
                + "\n"
                + con.execute("EXPLAIN ANALYZE " + sql, params).fetchone()[1]
            )
        (output / "query_plans.txt").write_text("\n\n".join(plans), encoding="utf-8")
        result = dict(
            status="passed",
            method="offline import; independent source-to-database comparison",
            event_counts=dict(Counter(e["event_type"] for e in expected.values())),
            metrics=metrics,
            full_payloads_equal=True,
            all_session_totals_equal=True,
            a1_tables_preserved=preserved,
            unmatched_stations=0,
            unmatched_events=0,
            meter_monotonicity="passed",
            connector_session_overlap="none",
            a1_sha256=provenance["a1_sha256"],
            event_stream_sha256=sha256(ROOT / "data/events/events.jsonl.gz"),
            query_timings=timings,
            full_dataset_mqtt_replayed=False,
        )
    result["a2_database_sha256"] = sha256(path)
    (output / "summary.json").write_text(
        json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8"
    )
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", type=Path, default=DEFAULT_DB)
    p.add_argument("--output", type=Path, default=ROOT / "validation/member_c")
    args = p.parse_args()
    verify(args.db, args.output)
