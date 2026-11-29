"""Map Assignment 1 station groups to instructor-generator inputs without changing IDs."""

import math
from collections import defaultdict
from pathlib import Path
from .common import read_csv, write_csv, write_json, digest


def positive(value):
    try:
        n = float(value)
        return n if math.isfinite(n) and n > 0 else None
    except (ValueError, TypeError):
        return None


def prepare(source, output):
    source, output = Path(source), Path(output)
    stations = read_csv(source / "ev_stations_clean.csv")
    details = {r["record_id"]: r for r in read_csv(source / "chargers_cleaned.csv")}
    links = defaultdict(list)
    for r in read_csv(source / "station_record_map.csv"):
        if r["record_id"] not in details:
            raise ValueError("Lineage references a missing source record")
        links[r["station_id"]].append(details[r["record_id"]])
    aug = {r["station_id"]: r for r in read_csv(source / "dc_augmented.csv")}
    if len({s["station_id"] for s in stations}) != len(stations):
        raise ValueError("Assignment 1 station IDs are not unique")
    rows, metadata, audit = [], [], []
    for s in sorted(stations, key=lambda x: x["station_id"]):
        if s["charger_type"] != "DC":
            continue
        sid = s["station_id"]
        try:
            lat, lon = float(s["latitude"]), float(s["longitude"])
        except ValueError as e:
            raise ValueError(f"Invalid coordinates for {sid}") from e
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError(f"Out-of-range coordinates for {sid}")
        records = [r for r in links[sid] if r["charger_type"] == "DC"]
        if not records:
            raise ValueError(f"No DC lineage for {sid}")
        powers = [positive(r.get("power_max_kw")) for r in records]
        powers = [p for p in powers if p is not None]
        plugs = [positive(r.get("number_of_plugs")) for r in records]
        plugs = [int(p) for p in plugs if p is not None and p.is_integer()]
        # Max, not sum: multiple reports may describe the same physical plugs.
        max_kw = max(powers) if powers else 50.0
        connectors = max(plugs) if plugs else 1
        site = "urban" if s["sa4_name"].startswith("Sydney -") else "regional"
        rows.append(
            dict(
                station_id=sid,
                name=s["station_name"] or s["station_address"],
                lat=lat,
                lon=lon,
                site_type=site,
                connectors=connectors,
                max_kw=max_kw,
            )
        )
        a = aug.get(sid, {})
        metadata.append(
            dict(
                station_id=sid,
                name=s["station_name"],
                address=s["station_address"],
                operator=s["operator_name"],
                plug_types=a.get("ocm_plug_types", ""),
                latitude=lat,
                longitude=lon,
                sa4_code=s["sa4_code"],
                sa4_name=s["sa4_name"],
                connectors=connectors,
                max_kw=max_kw,
                site_type=site,
            )
        )
        audit.append(
            dict(
                station_id=sid,
                source_dc_records=len(records),
                power_rule="maximum_observed_rating" if powers else "assumed_50kw",
                plugs_rule="maximum_observed_count" if plugs else "assumed_one",
                heterogeneous_dc_power=len(set(powers)) > 1,
                site_type_rule="Sydney SA4 prefix heuristic",
                station_name_fallback=not bool(s["station_name"]),
            )
        )
    if not rows:
        raise ValueError("No DC station groups in Assignment 1 input")
    write_csv(output / "stations_input.csv", rows)
    write_csv(output / "station_metadata.csv", metadata)
    write_csv(output / "station_mapping_audit.csv", audit)
    summary = dict(
        source_station_groups=len(stations),
        selected_dc_groups=len(rows),
        connectors=sum(r["connectors"] for r in rows),
        missing_power_assumptions=sum(r["power_rule"] == "assumed_50kw" for r in audit),
        missing_plug_assumptions=sum(r["plugs_rule"] == "assumed_one" for r in audit),
        inputs={
            n: digest(source / n)
            for n in [
                "ev_stations_clean.csv",
                "chargers_cleaned.csv",
                "station_record_map.csv",
                "dc_augmented.csv",
            ]
        },
        caveats=[
            "Station groups reuse A1 IDs; physical uniqueness was not independently verified.",
            "Each simulated connector uses the maximum observed site power; heterogeneous equipment is simplified.",
            "Urban/regional and fallback names are modelling choices, not verified source facts.",
        ],
    )
    write_json(output / "mapping_summary.json", summary)
    return summary
