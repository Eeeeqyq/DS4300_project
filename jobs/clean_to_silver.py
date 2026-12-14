"""Step 4: read raw files with Spark, type and clean them, write silver Iceberg tables."""

import unicodedata

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import (ensure_namespaces, latest_raw_date, log, raw_manifest, raw_path, spark_session,
                    write_json, write_table)

JOB = "silver"


def _accent_map():
    """Accented Latin letters (U+00C0..U+017F) and their plain ASCII letters."""
    src, dst = [], []
    for cp in range(0xC0, 0x180):
        ch = chr(cp)
        base = unicodedata.normalize("NFKD", ch).encode("ascii", "ignore").decode()
        if len(base) == 1 and base.isalpha():
            src.append(ch)
            dst.append(base)
    return "".join(src), "".join(dst)


ACCENTED, PLAIN = _accent_map()
WHITESPACE = r"[\s\u00a0\u2007\u202f]+"   # \s plus non-breaking spaces


def normalize_key(c):
    """Station code -> join key: no diacritics, upper-case, no whitespace ('T32007 ' -> 'T32007'); '' -> NULL."""
    k = F.regexp_replace(F.upper(F.translate(c, ACCENTED, PLAIN)), WHITESPACE, "")
    return F.when(k == "", F.lit(None)).otherwise(k)


def normalize_name(c):
    """Station name -> fallback join key: no diacritics or punctuation, upper-case, single spaces."""
    n = F.upper(F.translate(c, ACCENTED, PLAIN))
    n = F.trim(F.regexp_replace(F.regexp_replace(n, r"[^A-Z0-9]+", " "), r"\s+", " "))
    return F.when(n == "", F.lit(None)).otherwise(n)


def jsonable(v):
    """Spark value -> JSON-friendly value."""
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return int(v) if v.is_integer() else v
    return str(v)


def clean_text(c):
    t = F.trim(F.regexp_replace(c, WHITESPACE, " "))
    return F.when(t == "", F.lit(None)).otherwise(t)


def key_change_stats(df, raw_col, key_col):
    """How many raw keys normalization changed, and why."""
    r = F.col(raw_col)
    row = df.filter(r.isNotNull()).agg(
        F.count("*").alias("rows_with_key"),
        F.sum((r != F.col(key_col)).cast("int")).alias("rows_changed"),
        F.sum(F.col(raw_col).rlike(r"(^\s|\s$)").cast("int")).alias("leading_or_trailing_whitespace"),
        F.sum(F.col(raw_col).rlike(r"[a-z]").cast("int")).alias("lowercase_letters"),
        F.sum(F.col(raw_col).rlike(r"[^\x00-\x7F]").cast("int")).alias("non_ascii_characters"),
        F.countDistinct(r).alias("distinct_raw_values"),
        F.countDistinct(F.col(key_col)).alias("distinct_normalized_keys"),
    ).first().asDict()
    return {k: int(v or 0) for k, v in row.items()}


# ------------------------------------------------------------------ trips

TRIP_COLUMNS = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
                "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng",
                "member_casual"]
TRIP_RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType()) for c in TRIP_COLUMNS])
TS_FORMAT = "yyyy-MM-dd HH:mm:ss[.SSSSSS]"   # Postgres COPY output


def clean_trips(spark, report):
    date = latest_raw_date("trips")
    manifest = raw_manifest("trips", date)
    raw = (spark.read.option("header", True).option("mode", "PERMISSIVE")
           # keep trailing spaces so key normalization can be measured
           .option("ignoreLeadingWhiteSpace", False).option("ignoreTrailingWhiteSpace", False)
           .schema(TRIP_RAW_SCHEMA).csv(raw_path("trips", date, "trips.csv.gz")))

    typed = raw.select(
        clean_text(F.col("ride_id")).alias("ride_id"),
        F.lower(clean_text(F.col("rideable_type"))).alias("rideable_type"),
        F.to_timestamp("started_at", TS_FORMAT).alias("started_at"),
        F.to_timestamp("ended_at", TS_FORMAT).alias("ended_at"),
        clean_text(F.col("start_station_name")).alias("start_station_name"),
        F.col("start_station_id").alias("start_station_id_raw"),
        normalize_key(F.col("start_station_id")).alias("start_station_key"),
        normalize_name(F.col("start_station_name")).alias("start_station_name_norm"),
        clean_text(F.col("end_station_name")).alias("end_station_name"),
        F.col("end_station_id").alias("end_station_id_raw"),
        normalize_key(F.col("end_station_id")).alias("end_station_key"),
        normalize_name(F.col("end_station_name")).alias("end_station_name_norm"),
        *[F.col(c).cast(T.DoubleType()).alias(c) for c in ("start_lat", "start_lng", "end_lat", "end_lng")],
        F.lower(clean_text(F.col("member_casual"))).alias("member_casual"),
        # raw text, to count parse failures
        F.col("started_at").alias("_started_raw"), F.col("ended_at").alias("_ended_raw"),
    )
    dur = (F.col("ended_at").cast("double") - F.col("started_at").cast("double"))
    typed = (typed
             .withColumn("ride_date", F.to_date("started_at"))
             .withColumn("duration_sec", F.round(dur).cast(T.IntegerType()))
             .withColumn("flag_bad_timestamp", F.col("started_at").isNull() | F.col("ended_at").isNull())
             .withColumn("flag_negative_duration", F.coalesce(dur < 0, F.lit(False)))
             .withColumn("flag_over_24h", F.coalesce(dur > 86400, F.lit(False)))
             .withColumn("flag_missing_start_station", F.col("start_station_key").isNull())
             .withColumn("flag_missing_end_station", F.col("end_station_key").isNull())
             .withColumn("flag_missing_end_coords", F.col("end_lat").isNull() | F.col("end_lng").isNull()))

    # Duplicate ride_id rows would double count rides: keep the first, move the rest aside.
    w = Window.partitionBy("ride_id").orderBy("started_at", "ended_at", "start_station_key")
    ranked = typed.withColumn("_dup_rank", F.row_number().over(w)).cache()
    exact_dupes = ranked.count() - ranked.drop("_dup_rank").distinct().count()

    trips = ranked.filter("_dup_rank = 1").drop("_dup_rank", "_started_raw", "_ended_raw")
    dupes = ranked.filter("_dup_rank > 1").drop("_started_raw", "_ended_raw").withColumnRenamed(
        "_dup_rank", "duplicate_number")

    stats = ranked.agg(
        F.count("*").alias("raw_rows"),
        F.sum((F.col("_dup_rank") > 1).cast("int")).alias("duplicate_ride_id_rows"),
        F.sum(F.col("ride_id").isNull().cast("int")).alias("null_ride_id"),
        F.sum((F.col("started_at").isNull() & F.col("_started_raw").isNotNull()).cast("int")).alias(
            "unparseable_started_at"),
        F.sum((F.col("ended_at").isNull() & F.col("_ended_raw").isNotNull()).cast("int")).alias(
            "unparseable_ended_at"),
        *[F.sum(F.col(f).cast("int")).alias(f) for f in (
            "flag_bad_timestamp", "flag_negative_duration", "flag_over_24h", "flag_missing_start_station",
            "flag_missing_end_station", "flag_missing_end_coords")],
        F.date_format(F.min("started_at"), "yyyy-MM-dd HH:mm:ss").alias("min_started_at"),
        F.date_format(F.max("started_at"), "yyyy-MM-dd HH:mm:ss").alias("max_started_at"),
    ).first().asDict()

    n_trips = write_table(trips, "silver.trips", partition_col="started_at",
                          comment="Bluebikes trips Apr-Jun 2026: typed, keys normalized, one row per ride_id")
    n_dupes = write_table(dupes, "silver.trip_duplicates", comment="Trip rows removed as duplicate ride_ids")
    ranked.unpersist()

    report["trips"] = {
        "raw_date": date, "raw_rows_manifest": manifest["row_count"],
        **{k: jsonable(v) for k, v in stats.items()},
        "exact_duplicate_rows": exact_dupes,
        "duplicate_handling": "removed: rows sharing a ride_id beyond the first (kept in silver.trip_duplicates). "
                              "Rides that cross a month boundary are published in both monthly files.",
        "duplicates_by_start_date": {str(r["d"]): r["n"] for r in ranked.filter("_dup_rank > 1").groupBy(
            F.date_format("ride_date", "yyyy-MM-dd").alias("d")).agg(F.count("*").alias("n")).collect()},
        "silver_rows": n_trips, "silver_duplicate_rows": n_dupes,
        "start_key_normalization": key_change_stats(typed, "start_station_id_raw", "start_station_key"),
        "end_key_normalization": key_change_stats(typed, "end_station_id_raw", "end_station_key"),
    }
    log(JOB, f"silver.trips: {n_trips:,} rows (raw {stats['raw_rows']:,}, duplicates removed {n_dupes:,})")


# ------------------------------------------------------------------ GBFS stations

STATION_SCHEMA = T.StructType([
    T.StructField("_id", T.StringType()),
    T.StructField("station_id", T.StringType()),
    T.StructField("short_name", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("region_id", T.StringType()),
    T.StructField("capacity", T.IntegerType()),
    T.StructField("legacy_id", T.StringType()),
    T.StructField("external_id", T.StringType()),
    T.StructField("has_kiosk", T.BooleanType()),
    T.StructField("station_type", T.StringType()),
    T.StructField("electric_bike_surcharge_waiver", T.BooleanType()),
    T.StructField("eightd_has_key_dispenser", T.BooleanType()),
    T.StructField("rental_methods", T.ArrayType(T.StringType())),
    T.StructField("eightd_station_services", T.ArrayType(T.StringType())),
    T.StructField("rental_uris", T.StructType([
        T.StructField("android", T.StringType()), T.StructField("ios", T.StringType()),
        T.StructField("web", T.StringType())])),
    T.StructField("_feed", T.StructType([
        T.StructField("last_updated", T.LongType()), T.StructField("ttl", T.LongType()),
        T.StructField("version", T.StringType()), T.StructField("source_url", T.StringType()),
        T.StructField("snapshot_file", T.StringType()), T.StructField("fetched_at", T.StringType())])),
    T.StructField("_corrupt_record", T.StringType()),
])


def clean_stations(spark, report):
    date = latest_raw_date("stations")
    manifest = raw_manifest("stations", date)
    raw = (spark.read.schema(STATION_SCHEMA).option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(raw_path("stations", date, "stations.jsonl"))).cache()
    corrupt = raw.filter(F.col("_corrupt_record").isNotNull()).count()

    flat = raw.select(
        clean_text(F.col("station_id")).alias("station_id"),
        F.col("short_name").alias("short_name_raw"),
        normalize_key(F.col("short_name")).alias("station_key"),
        clean_text(F.col("name")).alias("station_name"),
        normalize_name(F.col("name")).alias("station_name_norm"),
        F.col("lat").alias("lat"), F.col("lon").alias("lon"),
        clean_text(F.col("region_id")).alias("region_id"),
        F.col("capacity").alias("capacity"),
        clean_text(F.col("legacy_id")).alias("legacy_id"),
        clean_text(F.col("external_id")).alias("external_id"),
        F.col("has_kiosk"), F.lower(clean_text(F.col("station_type"))).alias("station_type"),
        F.col("electric_bike_surcharge_waiver"), F.col("eightd_has_key_dispenser"),
        F.size(F.coalesce(F.col("rental_methods"), F.array())).cast("int").alias("rental_method_count"),
        # nested objects -> columns
        F.col("rental_uris.android").alias("rental_uri_android"),
        F.col("rental_uris.ios").alias("rental_uri_ios"),
        F.col("rental_uris.web").alias("rental_uri_web"),
        F.to_timestamp(F.from_unixtime(F.col("_feed.last_updated"))).alias("feed_last_updated"),
        F.col("_feed.ttl").cast("int").alias("feed_ttl_sec"),
        F.col("_feed.version").alias("feed_version"),
        F.col("_feed.snapshot_file").alias("feed_snapshot_file"),
        F.to_timestamp(F.col("_feed.fetched_at")).alias("feed_fetched_at"),
        F.col("rental_methods"),
    )

    # Repeated station_id = true duplicate -> remove.
    # Shared short_name = two real stations -> keep both, flag, join on the larger one.
    w_id = Window.partitionBy("station_id").orderBy(F.col("capacity").desc_nulls_last())
    w_key = Window.partitionBy("station_key").orderBy(F.col("capacity").desc_nulls_last(), "station_id")
    flat = flat.withColumn("_id_rank", F.row_number().over(w_id))
    dup_station_ids = flat.filter("_id_rank > 1").count()
    flat = flat.filter("_id_rank = 1").drop("_id_rank")
    flat = (flat.withColumn("_key_rows", F.count("*").over(Window.partitionBy("station_key")))
            .withColumn("_key_rank", F.row_number().over(w_key))
            .withColumn("flag_duplicate_key", F.col("station_key").isNotNull() & (F.col("_key_rows") > 1))
            .withColumn("is_primary_for_key", F.col("station_key").isNotNull() & (F.col("_key_rank") == 1))
            .drop("_key_rows", "_key_rank"))

    stations = flat.drop("rental_methods")
    methods = flat.select("station_id", "station_key",
                          F.posexplode("rental_methods").alias("method_position", "rental_method"))
    methods = methods.withColumn("rental_method", F.upper(clean_text(F.col("rental_method"))))

    n_st = write_table(stations, "silver.stations", comment="Bluebikes GBFS stations, flattened, one row per station_id")
    n_m = write_table(methods, "silver.station_rental_methods",
                      comment="Child table exploded from stations.rental_methods")
    dup_keys = stations.filter("flag_duplicate_key").select("station_key").distinct().count()
    report["stations"] = {
        "raw_date": date, "raw_documents_manifest": manifest["row_count"], "corrupt_records": corrupt,
        "duplicate_station_id_rows_removed": dup_station_ids,
        "station_keys_shared_by_several_stations": dup_keys,
        "stations_without_short_name": stations.filter(F.col("station_key").isNull()).count(),
        "duplicate_handling": "repeated station_id removed; shared short_name flagged (flag_duplicate_key), "
                              "largest-capacity station used for joins (is_primary_for_key)",
        "silver_rows": n_st, "rental_method_rows": n_m,
        "key_normalization": key_change_stats(stations, "short_name_raw", "station_key"),
    }
    raw.unpersist()
    log(JOB, f"silver.stations: {n_st:,} rows; silver.station_rental_methods: {n_m:,} rows")


# ------------------------------------------------------------------ Open-Meteo weather

DAILY_VARS = ["temperature_2m_max", "temperature_2m_min", "temperature_2m_mean", "precipitation_sum", "rain_sum",
              "snowfall_sum", "precipitation_hours", "wind_speed_10m_max", "weather_code"]
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "wind_speed_10m", "weather_code"]


def _arrays(fields):
    return T.StructType([T.StructField("time", T.ArrayType(T.StringType()))] +
                        [T.StructField(v, T.ArrayType(T.DoubleType())) for v in fields])


def _units(fields):
    return T.StructType([T.StructField(v, T.StringType()) for v in ["time"] + fields])


WEATHER_SCHEMA = T.StructType([
    T.StructField("_id", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
    T.StructField("elevation", T.DoubleType()), T.StructField("timezone", T.StringType()),
    T.StructField("utc_offset_seconds", T.IntegerType()),
    T.StructField("daily_units", _units(DAILY_VARS)), T.StructField("daily", _arrays(DAILY_VARS)),
    T.StructField("hourly_units", _units(HOURLY_VARS)), T.StructField("hourly", _arrays(HOURLY_VARS)),
    T.StructField("_request", T.StructType([T.StructField("month", T.StringType()),
                                            T.StructField("url", T.StringType()),
                                            T.StructField("file", T.StringType())])),
    T.StructField("_corrupt_record", T.StringType()),
])

DAILY_RENAME = {"temperature_2m_max": "temperature_max_f", "temperature_2m_min": "temperature_min_f",
                "temperature_2m_mean": "temperature_mean_f", "precipitation_sum": "precipitation_in",
                "rain_sum": "rain_in", "snowfall_sum": "snowfall_in", "precipitation_hours": "precipitation_hours",
                "wind_speed_10m_max": "wind_speed_max_mph", "weather_code": "weather_code"}
HOURLY_RENAME = {"temperature_2m": "temperature_f", "relative_humidity_2m": "relative_humidity_pct",
                 "precipitation": "precipitation_in", "rain": "rain_in", "wind_speed_10m": "wind_speed_mph",
                 "weather_code": "weather_code"}


def explode_series(docs, block, variables, rename):
    """One row per array position: arrays_zip the parallel arrays, then explode them together."""
    cols = [F.col(f"{block}.time").alias("time")] + [F.col(f"{block}.{v}").alias(v) for v in variables]
    zipped = docs.select(F.col("_id").alias("source_doc_id"), F.col("_request.month").alias("source_month"),
                         "latitude", "longitude", "elevation", "timezone", *cols)
    exploded = zipped.select("source_doc_id", "source_month", "latitude", "longitude", "elevation", "timezone",
                             F.posexplode(F.arrays_zip("time", *variables)).alias("array_position", "z"))
    out = exploded.select("source_doc_id", "source_month", "array_position", "latitude", "longitude",
                          F.col("elevation").alias("elevation_m"), "timezone", F.col("z.time").alias("time"),
                          *[F.col(f"z.{v}").alias(rename[v]) for v in variables])
    return out.withColumn("weather_code", F.col("weather_code").cast(T.IntegerType()))


def clean_weather(spark, report):
    date = latest_raw_date("weather")
    manifest = raw_manifest("weather", date)
    docs = (spark.read.schema(WEATHER_SCHEMA).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .json(raw_path("weather", date, "weather.jsonl"))).cache()
    corrupt = docs.filter(F.col("_corrupt_record").isNotNull()).count()

    # We requested F / inch / mph; fail on anything else.
    units = docs.select(F.col("daily_units.temperature_2m_max").alias("t"),
                        F.col("daily_units.precipitation_sum").alias("p"),
                        F.col("daily_units.wind_speed_10m_max").alias("w")).distinct().collect()
    for u in units:
        if u.t != "°F" or u.p != "inch" or u.w not in ("mp/h", "mph"):
            raise RuntimeError(f"unexpected Open-Meteo units {u}")

    daily = explode_series(docs, "daily", DAILY_VARS, DAILY_RENAME).withColumn("weather_date", F.to_date("time"))
    hourly = (explode_series(docs, "hourly", HOURLY_VARS, HOURLY_RENAME)
              .withColumn("weather_ts", F.to_timestamp("time", "yyyy-MM-dd'T'HH:mm"))
              .withColumn("weather_date", F.to_date("weather_ts"))
              .withColumn("weather_hour", F.hour("weather_ts")))

    # If monthly responses overlap, keep the later month's value.
    def dedupe(df, key):
        w = Window.partitionBy(key).orderBy(F.col("source_month").desc())
        ranked = df.withColumn("_r", F.row_number().over(w))
        return ranked.filter("_r = 1").drop("_r", "time"), ranked.filter("_r > 1").count()

    daily_entries, hourly_entries = daily.count(), hourly.count()
    daily, daily_dupes = dedupe(daily, "weather_date")
    hourly, hourly_dupes = dedupe(hourly, "weather_ts")

    n_d = write_table(daily.select("weather_date", *DAILY_RENAME.values(), "latitude", "longitude", "elevation_m",
                                   "timezone", "source_doc_id", "source_month", "array_position"),
                      "silver.weather_daily", comment="Open-Meteo daily weather, Boston, one row per date (F, in, mph)")
    n_h = write_table(hourly.select("weather_ts", "weather_date", "weather_hour", *HOURLY_RENAME.values(),
                                    "source_doc_id", "source_month", "array_position"),
                      "silver.weather_hourly", partition_col="weather_ts",
                      comment="Child table: Open-Meteo hourly weather, one row per local hour")
    report["weather"] = {
        "raw_date": date, "raw_documents_manifest": manifest["row_count"], "corrupt_records": corrupt,
        "daily_entries_in_raw_arrays": daily_entries, "hourly_entries_in_raw_arrays": hourly_entries,
        "duplicate_days_removed": daily_dupes, "duplicate_hours_removed": hourly_dupes,
        "silver_daily_rows": n_d, "silver_hourly_rows": n_h,
        "key_normalization": "join key is the calendar date: arrays carry ISO 'yyyy-MM-dd' text, parsed to DATE; "
                             "trips use to_date(started_at). Both are Boston local time.",
    }
    docs.unpersist()
    log(JOB, f"silver.weather_daily: {n_d} rows; silver.weather_hourly: {n_h} rows")


def main():
    spark = spark_session("clean-to-silver")
    ensure_namespaces(spark)
    report = {}
    clean_trips(spark, report)
    clean_stations(spark, report)
    clean_weather(spark, report)
    write_json("silver_report.json", report)
    spark.stop()
    log(JOB, "done")


if __name__ == "__main__":
    main()
