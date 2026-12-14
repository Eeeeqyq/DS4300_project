"""Step 6: trace three rides from Postgres -> S3 raw -> silver -> gold. Writes output/record_traces.md."""

import gzip
import io

from pyspark.sql import functions as F

from common import OUTPUT, RAW_BUCKET, latest_raw_date, log, pg_connect, raw_key, s3, spark_session

JOB = "trace"

# (why this ride, filter on gold.trips_enriched)
PICKS = [
    ("Station code with a trailing space in the source that normalization fixes",
     "start_station_id_raw RLIKE '\\\\s$' AND end_match_method = 'station_key' AND member_casual = 'member'"),
    ("End station had no code in the source and was matched by name",
     "end_match_method = 'station_name'"),
    ("Casual classic-bike trip on a rainy day, matched by code at both ends",
     "start_match_method = 'station_key' AND end_match_method = 'station_key' AND is_rainy "
     "AND member_casual = 'casual' AND rideable_type = 'classic_bike' AND NOT flag_over_24h"),
]
FALLBACK = "start_match_method = 'station_key' AND end_match_method = 'station_key'"

SILVER_COLS = ["ride_id", "ride_date", "started_at", "ended_at", "duration_sec", "start_station_id_raw",
               "start_station_key", "start_station_name", "end_station_id_raw", "end_station_key",
               "end_station_name", "end_station_name_norm", "member_casual", "rideable_type", "flag_over_24h"]
GOLD_COLS = ["ride_id", "ride_date", "start_match_method", "start_gbfs_station_key", "start_gbfs_station_id",
             "start_gbfs_station_name", "start_gbfs_capacity", "end_match_method", "end_gbfs_station_key",
             "end_gbfs_station_name", "end_gbfs_capacity", "temperature_max_f", "daytime_precip_in",
             "rain_level", "is_rainy", "temp_band"]


def source_rows(ride_id):
    with pg_connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT * FROM trips WHERE ride_id = %s", (ride_id,))
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def raw_lines(ride_ids):
    """Stream the raw gzip CSV once; return its header and the lines for these rides."""
    key = raw_key("trips", latest_raw_date("trips"), "trips.csv.gz")
    stream = s3().get_object(Bucket=RAW_BUCKET, Key=key)["Body"]
    found, header = {r: [] for r in ride_ids}, None
    with gzip.GzipFile(fileobj=stream) as gz:
        for line in io.TextIOWrapper(gz, encoding="utf-8"):
            line = line.rstrip("\n")
            if header is None:
                header = line
                continue
            rid = line.split(",", 1)[0].strip('"')
            if rid in found:
                found[rid].append(line)
    return f"s3://{RAW_BUCKET}/{key}", header, found


def fmt(obj):
    if isinstance(obj, dict):
        return "\n".join(f"{k:28s} {v!r}" for k, v in obj.items())
    if isinstance(obj, list):
        return "\n".join(fmt(x) + "\n" if isinstance(x, dict) else repr(x) for x in obj)
    return str(obj)


def block(title, obj):
    return [f"**{title}**", "", "```", fmt(obj), "```", ""]


def pick_rides(te):
    picks = []
    for why, cond in PICKS:
        row = te.filter(cond).orderBy("ride_id").select("ride_id").limit(1).collect()
        if not row:
            why = f"{why} (none found; using a trip matched at both ends)"
            row = te.filter(FALLBACK).orderBy("ride_id").select("ride_id").limit(1).collect()
        picks.append((why, row[0]["ride_id"]))
    return picks


def main():
    spark = spark_session("trace-records")
    te = spark.table("gold.trips_enriched")
    picks = pick_rides(te)
    raw_uri, header, lines = raw_lines([rid for _, rid in picks])

    md = ["# Record traces (Step 6)", "",
          "Three rides followed from the source system to the curated tables. Re-check any of them by hand:", "",
          "```sql", "-- Postgres (RDS):   SELECT * FROM trips WHERE ride_id = '<id>';",
          "-- Spark/Athena:     SELECT * FROM silver.trips WHERE ride_id = '<id>';",
          "--                   SELECT * FROM gold.trips_enriched WHERE ride_id = '<id>';", "```", ""]
    for i, (why, rid) in enumerate(picks, 1):
        silver = spark.table("silver.trips").filter(F.col("ride_id") == rid).select(*SILVER_COLS).collect()
        g = te.filter(F.col("ride_id") == rid).select(*GOLD_COLS).first().asDict()
        daily = (spark.table("gold.daily_ridership_weather").filter(F.col("ride_date") == g["ride_date"])
                 .select("ride_date", "total_trips", "member_trips", "casual_trips", "rain_level", "temp_band")
                 .first().asDict())
        md += [f"## Record {i}: `{rid}`", "", f"Why this one: {why}", ""]
        md += block("1. Source system: RDS Postgres bluebikes.public.trips", source_rows(rid))
        md += block(f"2. Bronze: {raw_uri}", [header] + lines[rid])
        md += block("3. Silver: silver.trips", [r.asDict() for r in silver])
        md += block("4. Gold: gold.trips_enriched", g)
        md += block("5. Gold aggregate it is counted in: gold.daily_ridership_weather", daily)
        if g["start_gbfs_station_key"]:
            flow = (spark.table("gold.station_daily_flow")
                    .filter((F.col("station_key") == g["start_gbfs_station_key"])
                            & (F.col("ride_date") == g["ride_date"]))
                    .select("station_key", "station_name", "ride_date", "departures", "arrivals", "net_outflow",
                            "capacity", "net_outflow_per_dock").first())
            md += block("6. Gold aggregate (start station): gold.station_daily_flow", flow.asDict() if flow else {})
        log(JOB, f"record {i}: {rid} ({why[:60]})")
    (OUTPUT / "record_traces.md").write_text("\n".join(md))
    spark.stop()
    log(JOB, "done")


if __name__ == "__main__":
    main()
