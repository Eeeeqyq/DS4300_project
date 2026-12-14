"""Step 6: check counts and keys from raw -> silver -> gold. Exits 1 if a hard check fails."""

import sys
from functools import reduce

from pyspark.sql import functions as F

from common import latest_raw_date, log, raw_manifest, raw_path, spark_session, write_json, OUTPUT
from clean_to_silver import STATION_SCHEMA, TRIP_RAW_SCHEMA, WEATHER_SCHEMA

JOB = "validate"
checks = []


def check(name, actual, expected=None, hard=True, note=""):
    passed = True if expected is None else actual == expected
    checks.append({"check": name, "actual": actual, "expected": expected,
                   "passed": passed, "severity": "hard" if hard else "info", "note": note})
    flag = "PASS" if passed else ("FAIL" if hard else "NOTE")
    log(JOB, f"{flag:4s} {name}: {actual}" + ("" if expected is None else f" (expected {expected})"))


def nulls(df, *cols):
    return df.filter(reduce(lambda a, b: a | b, [F.col(c).isNull() for c in cols])).count()


def dup_keys(df, *cols):
    return df.groupBy(*cols).count().filter("count > 1").count()


def main():
    spark = spark_session("validate")
    t = spark.table

    # ------------------------------------------------------------------ raw -> clean
    d_trips, d_st, d_w = (latest_raw_date(x) for x in ("trips", "stations", "weather"))
    raw_trips = spark.read.option("header", True).schema(TRIP_RAW_SCHEMA).csv(raw_path("trips", d_trips, "trips.csv.gz"))
    raw_st = spark.read.schema(STATION_SCHEMA).json(raw_path("stations", d_st, "stations.jsonl"))
    raw_w = spark.read.schema(WEATHER_SCHEMA).json(raw_path("weather", d_w, "weather.jsonl"))

    n_raw_trips = raw_trips.count()
    n_raw_st = raw_st.count()
    n_raw_w = raw_w.count()
    raw_days = raw_w.select(F.sum(F.size("daily.time"))).first()[0]
    raw_hours = raw_w.select(F.sum(F.size("hourly.time"))).first()[0]
    raw_methods = raw_st.select(F.sum(F.size(F.coalesce("rental_methods", F.array())))).first()[0]

    s_trips, s_dupes = t("silver.trips").count(), t("silver.trip_duplicates").count()
    s_st, s_methods = t("silver.stations").count(), t("silver.station_rental_methods").count()
    s_days, s_hours = t("silver.weather_daily").count(), t("silver.weather_hourly").count()

    check("raw trips rows = manifest row_count", n_raw_trips, raw_manifest("trips", d_trips)["row_count"])
    check("raw station docs = manifest row_count", n_raw_st, raw_manifest("stations", d_st)["row_count"])
    check("raw weather docs = manifest row_count", n_raw_w, raw_manifest("weather", d_w)["row_count"])
    check("raw trips = silver.trips + silver.trip_duplicates", s_trips + s_dupes, n_raw_trips)
    check("raw station docs = silver.stations (+ duplicate station_ids removed)", s_st, n_raw_st, hard=False,
          note="differs only if the feed repeated a station_id")
    check("raw rental_methods array elements = silver.station_rental_methods", s_methods, raw_methods)
    check("raw daily array entries = silver.weather_daily", s_days, raw_days, hard=False,
          note="differs only if monthly responses overlapped")
    check("raw hourly array entries = silver.weather_hourly", s_hours, raw_hours, hard=False)

    # ------------------------------------------------------------------ clean -> curated
    te, daily, flow = t("gold.trips_enriched"), t("gold.daily_ridership_weather"), t("gold.station_daily_flow")
    n_te, n_daily, n_flow = te.count(), daily.count(), flow.count()
    start_known = te.filter(F.col("start_match_method").isin("station_key", "station_name")).count()
    end_known = te.filter(F.col("end_match_method").isin("station_key", "station_name")).count()

    check("gold.trips_enriched rows = silver.trips rows (left joins, no fan-out)", n_te, s_trips)
    check("gold.daily_ridership_weather rows = distinct ride dates", n_daily,
          t("silver.trips").select("ride_date").distinct().count())
    check("sum(daily.total_trips) = gold.trips_enriched rows",
          daily.select(F.sum("total_trips")).first()[0], n_te)
    check("sum(station_daily_flow.departures) = trips starting at a known station",
          flow.select(F.sum("departures")).first()[0], start_known)
    check("sum(station_daily_flow.arrivals) = trips ending at a known station",
          flow.select(F.sum("arrivals")).first()[0], end_known)

    # ------------------------------------------------------------------ join keys
    check("gold.trips_enriched: ride_id nulls", nulls(te, "ride_id"), 0)
    check("gold.trips_enriched: duplicate ride_id", dup_keys(te, "ride_id"), 0)
    check("gold.trips_enriched: ride_date nulls", nulls(te, "ride_date"), 0)
    check("gold.trips_enriched: matched start rows with null GBFS key",
          te.filter(F.col("start_match_method").isin("station_key", "station_name")
                    & F.col("start_gbfs_station_key").isNull()).count(), 0)
    check("gold.trips_enriched: rows with no start station recorded (dockless e-bike starts)",
          te.filter("start_match_method = 'no_station_recorded'").count(), hard=False,
          note="expected: e-bikes can be picked up away from a dock; kept, but excluded from station tables")
    check("gold.daily_ridership_weather: ride_date nulls", nulls(daily, "ride_date"), 0)
    check("gold.daily_ridership_weather: duplicate ride_date", dup_keys(daily, "ride_date"), 0)
    check("gold.daily_ridership_weather: days without weather", nulls(daily, "temperature_max_f"), 0)
    check("gold.station_daily_flow: null (station_key, ride_date)", nulls(flow, "station_key", "ride_date"), 0)
    check("gold.station_daily_flow: duplicate (station_key, ride_date)", dup_keys(flow, "station_key", "ride_date"), 0)
    check("gold.station_daily_flow: rows without capacity", nulls(flow, "capacity"), 0)
    st = t("silver.stations")
    check("silver.stations: duplicate station_id", dup_keys(st, "station_id"), 0)
    check("silver.stations: duplicate station_key among join representatives",
          dup_keys(st.filter("is_primary_for_key"), "station_key"), 0)
    check("silver.weather_daily: duplicate weather_date", dup_keys(t("silver.weather_daily"), "weather_date"), 0)

    counts = {
        "source_datasets": [
            {"dataset": "Bluebikes trips", "raw": n_raw_trips, "clean": s_trips,
             "difference": n_raw_trips - s_trips, "explanation": f"{s_dupes} duplicate ride_id rows removed"},
            {"dataset": "GBFS stations", "raw": n_raw_st, "clean": s_st, "difference": n_raw_st - s_st,
             "explanation": f"+ child table silver.station_rental_methods: {s_methods} rows"},
            {"dataset": "Open-Meteo weather", "raw": n_raw_w, "clean": s_days, "difference": None,
             "explanation": f"{n_raw_w} monthly documents exploded into {s_days} days and {s_hours} hours"},
        ],
        "curated_tables": [
            {"table": "gold.trips_enriched", "rows": n_te, "built_from": "silver.trips + stations + weather_daily",
             "expected": f"{s_trips} (one per clean trip)"},
            {"table": "gold.daily_ridership_weather", "rows": n_daily, "built_from": "gold.trips_enriched + weather",
             "expected": "one per day with trips (91 for Apr-Jun)"},
            {"table": "gold.station_daily_flow", "rows": n_flow, "built_from": "gold.trips_enriched + stations",
             "expected": "one per station and day with at least one departure or arrival"},
        ],
    }
    hard_failures = [c for c in checks if c["severity"] == "hard" and not c["passed"]]
    write_json("validation_report.json", {"counts": counts, "checks": checks, "hard_failures": len(hard_failures)})

    md = ["# Validation report", "", "## Row counts", "", "| Dataset | Raw | Clean | Note |", "|---|---:|---:|---|"]
    md += [f"| {r['dataset']} | {r['raw']:,} | {r['clean']:,} | {r['explanation']} |" for r in counts["source_datasets"]]
    md += ["", "| Curated table | Rows | Built from | Expected |", "|---|---:|---|---|"]
    md += [f"| {r['table']} | {r['rows']:,} | {r['built_from']} | {r['expected']} |" for r in counts["curated_tables"]]
    md += ["", "## Checks", "", "| Result | Check | Actual | Expected |", "|---|---|---:|---:|"]
    md += [f"| {'PASS' if c['passed'] else ('FAIL' if c['severity'] == 'hard' else 'NOTE')} | {c['check']} | "
           f"{c['actual']} | {'' if c['expected'] is None else c['expected']} |" for c in checks]
    (OUTPUT / "validation_report.md").write_text("\n".join(md) + "\n")
    spark.stop()
    if hard_failures:
        log(JOB, f"{len(hard_failures)} hard check(s) failed")
        sys.exit(1)
    log(JOB, f"all {sum(c['severity'] == 'hard' for c in checks)} hard checks passed")


if __name__ == "__main__":
    main()
