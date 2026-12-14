"""Step 5: join trips, stations and weather into the gold tables.

Left joins from trips (no ride is lost):
  trip station key  = stations.station_key   (fallback: normalized station name)
  trips.ride_date   = weather_daily.weather_date

gold.trips_enriched           one row per ride
gold.daily_ridership_weather  one row per day          (BQ1)
gold.station_daily_flow       one row per station/day  (BQ2)
gold.join_audit               join match counts        (Step 5)
"""

from pyspark.sql import functions as F

from common import ensure_namespaces, log, spark_session, write_json, write_table

JOB = "gold"
STATION_ATTRS = ["station_key", "station_id", "station_name", "capacity", "lat", "lon", "region_id", "station_type"]

# Business definitions
RAIN_LIGHT_IN, RAIN_HEAVY_IN = 0.05, 0.25    # daytime (7am-8pm) precipitation, inches
DAYTIME_HOURS = (7, 19)                      # 7:00 through 19:59 local


def weather_day(spark):
    """Daily weather + daytime rain (from hourly) + rain/temperature labels."""
    daily = spark.table("silver.weather_daily")
    hourly = spark.table("silver.weather_hourly").filter(F.col("weather_hour").between(*DAYTIME_HOURS))
    daytime = hourly.groupBy("weather_date").agg(
        F.round(F.sum("precipitation_in"), 3).alias("daytime_precip_in"),
        F.sum((F.col("precipitation_in") >= 0.01).cast("int")).alias("daytime_wet_hours"),
        F.round(F.avg("temperature_f"), 1).alias("daytime_avg_temp_f"),
    )
    w = daily.join(daytime, "weather_date", "left")
    rain = F.coalesce(F.col("daytime_precip_in"), F.col("precipitation_in"))
    return w.select(
        "weather_date", "temperature_max_f", "temperature_min_f", "temperature_mean_f", "precipitation_in",
        "rain_in", "precipitation_hours", "wind_speed_max_mph", "weather_code",
        "daytime_precip_in", "daytime_wet_hours", "daytime_avg_temp_f",
        F.when(rain >= RAIN_HEAVY_IN, "3 heavy rain").when(rain >= RAIN_LIGHT_IN, "2 light rain")
         .otherwise("1 dry").alias("rain_level"),
        (rain >= RAIN_LIGHT_IN).alias("is_rainy"),
        F.when(F.col("temperature_max_f") < 55, "1 cold (<55F)")
         .when(F.col("temperature_max_f") < 70, "2 cool (55-69F)")
         .when(F.col("temperature_max_f") < 80, "3 warm (70-79F)")
         .otherwise("4 hot (80F+)").alias("temp_band"),
    )


def attach_station(trips, stations, side):
    """Left-join one trip end to GBFS: by code first, then by name."""
    key, name = f"{side}_station_key", f"{side}_station_name_norm"
    by_key = stations.filter("is_primary_for_key").select(
        F.col("station_key").alias("_k"), *[F.col(c).alias(f"_k_{c}") for c in STATION_ATTRS])
    # only names that belong to exactly one station
    named = stations.filter(F.col("station_name_norm").isNotNull())
    unique_names = named.groupBy("station_name_norm").count().filter("count = 1").select("station_name_norm")
    by_name = named.join(unique_names, "station_name_norm").select(
        F.col("station_name_norm").alias("_n"), *[F.col(c).alias(f"_n_{c}") for c in STATION_ATTRS])

    t = trips.join(by_key, trips[key] == by_key["_k"], "left")
    t = t.join(by_name, t["_k"].isNull() & (t[name] == by_name["_n"]), "left")
    method = (F.when(F.col("_k").isNotNull(), "station_key")
              .when(F.col("_n").isNotNull(), "station_name")
              .when(F.col(key).isNull() & F.col(name).isNull(), "no_station_recorded")
              .otherwise("unmatched"))
    out_cols = {f"{side}_gbfs_{c}": F.coalesce(F.col(f"_k_{c}"), F.col(f"_n_{c}")) for c in STATION_ATTRS}
    t = t.withColumn(f"{side}_match_method", method)
    for c, expr in out_cols.items():
        t = t.withColumn(c, expr)
    return t.drop("_k", "_n", *[f"_k_{c}" for c in STATION_ATTRS], *[f"_n_{c}" for c in STATION_ATTRS])


def audit_rows(trips_enriched, stations, weather, used_station_keys):
    rows = []

    def add(join, side, outcome, n, distinct=None, examples=""):
        rows.append((join, side, outcome, int(n), None if distinct is None else int(distinct), examples))

    for side in ("start", "end"):
        key = f"{side}_station_key"
        by = trips_enriched.groupBy(f"{side}_match_method").agg(
            F.count("*").alias("n"), F.countDistinct(key).alias("d")).collect()
        for r in by:
            examples = ""
            if r[f"{side}_match_method"] == "unmatched":
                top = (trips_enriched.filter(F.col(f"{side}_match_method") == "unmatched")
                       .groupBy(key).count().orderBy(F.desc("count")).limit(8).collect())
                examples = ", ".join(f"{x[key]} ({x['count']})" for x in top)
            add(f"trips.{side}_station -> stations", "trips", r[f"{side}_match_method"], r["n"], r["d"], examples)

    unused = stations.filter("is_primary_for_key").join(used_station_keys, "station_key", "left_anti")
    ex = ", ".join(r["station_key"] for r in unused.orderBy("station_key").limit(8).collect())
    add("stations -> trips", "stations", "no trips in Apr-Jun 2026", unused.count(), unused.count(), ex)
    add("stations -> trips", "stations", "used by at least one trip", used_station_keys.count(),
        used_station_keys.count())
    dup_key = stations.filter("flag_duplicate_key AND NOT is_primary_for_key")
    add("stations -> trips", "stations", "shares a code with a larger station (not joined)", dup_key.count(),
        dup_key.select("station_key").distinct().count(),
        ", ".join(r["station_key"] for r in dup_key.limit(8).collect()))

    no_weather = trips_enriched.filter(F.col("temperature_max_f").isNull())
    add("trips.ride_date -> weather", "trips", "matched", trips_enriched.count() - no_weather.count(),
        trips_enriched.filter(F.col("temperature_max_f").isNotNull()).select("ride_date").distinct().count())
    add("trips.ride_date -> weather", "trips", "unmatched", no_weather.count(),
        no_weather.select("ride_date").distinct().count(),
        ", ".join(str(r["ride_date"]) for r in no_weather.select("ride_date").distinct().limit(8).collect()))
    trip_days = trips_enriched.select(F.col("ride_date").alias("weather_date")).distinct()
    w_unused = weather.join(trip_days, "weather_date", "left_anti")
    add("weather -> trips", "weather", "day with no trips", w_unused.count(), w_unused.count(),
        ", ".join(str(r["weather_date"]) for r in w_unused.limit(8).collect()))
    return rows


def main():
    spark = spark_session("build-gold")
    ensure_namespaces(spark)

    trips = spark.table("silver.trips")
    stations = spark.table("silver.stations")
    weather = weather_day(spark).cache()

    # ---------------------------------------------------------------- gold.trips_enriched
    t = attach_station(trips, stations, "start")
    t = attach_station(t, stations, "end")
    t = t.join(weather, t["ride_date"] == weather["weather_date"], "left").drop("weather_date")
    trips_enriched = t.select(
        "ride_id", "ride_date", "started_at", "ended_at", "duration_sec",
        F.round(F.col("duration_sec") / 60.0, 2).alias("duration_min"),
        "member_casual", "rideable_type",
        F.dayofweek("ride_date").alias("day_of_week"),
        F.dayofweek("ride_date").isin(1, 7).alias("is_weekend"),
        "start_station_id_raw", "start_station_key", "start_station_name", "start_match_method",
        *[f"start_gbfs_{c}" for c in STATION_ATTRS],
        "end_station_id_raw", "end_station_key", "end_station_name", "end_match_method",
        *[f"end_gbfs_{c}" for c in STATION_ATTRS],
        "start_lat", "start_lng", "end_lat", "end_lng",
        "temperature_max_f", "temperature_min_f", "temperature_mean_f", "precipitation_in", "daytime_precip_in",
        "daytime_wet_hours", "rain_level", "is_rainy", "temp_band", "weather_code",
        "flag_over_24h", "flag_negative_duration", "flag_missing_start_station", "flag_missing_end_station",
    )
    n_te = write_table(trips_enriched, "gold.trips_enriched", partition_col="started_at",
                       comment="One row per Bluebikes ride (Apr-Jun 2026) with GBFS station attributes and daily weather")
    te = spark.table("gold.trips_enriched").cache()

    # ---------------------------------------------------------------- gold.daily_ridership_weather (BQ1)
    ok_dur = ~(F.col("flag_over_24h") | F.col("flag_negative_duration"))
    started_at_dock = F.col("start_match_method").isin("station_key", "station_name")
    docks = (te.filter(started_at_dock).select("ride_date", "start_gbfs_station_key", "start_gbfs_capacity")
             .distinct().groupBy("ride_date")
             .agg(F.count("*").alias("active_stations"), F.sum("start_gbfs_capacity").alias("docks_at_active_stations")))

    def n(cond):
        return F.sum(cond.cast("int"))

    def avg_min(cond):
        return F.round(F.avg(F.when(cond & ok_dur, F.col("duration_min"))), 2)

    member, casual = F.col("member_casual") == "member", F.col("member_casual") == "casual"
    classic, electric = F.col("rideable_type") == "classic_bike", F.col("rideable_type") == "electric_bike"
    daily = te.groupBy("ride_date").agg(
        F.count("*").alias("total_trips"),
        n(member).alias("member_trips"), n(casual).alias("casual_trips"),
        n(classic).alias("classic_trips"), n(electric).alias("electric_trips"),
        n(started_at_dock).alias("trips_from_known_stations"),
        avg_min(member).alias("avg_duration_min_member"), avg_min(casual).alias("avg_duration_min_casual"),
    )
    daily = (daily.join(docks, "ride_date", "left")
             .join(weather, daily["ride_date"] == weather["weather_date"], "left").drop("weather_date")
             .withColumn("casual_share", F.round(F.col("casual_trips") / F.col("total_trips"), 4))
             .withColumn("trips_per_active_dock",
                         F.round(F.col("trips_from_known_stations") / F.col("docks_at_active_stations"), 3))
             .withColumn("day_of_week", F.dayofweek("ride_date"))
             .withColumn("is_weekend", F.dayofweek("ride_date").isin(1, 7)))
    n_daily = write_table(daily, "gold.daily_ridership_weather",
                          comment="One row per day: ridership by rider and bike type, docks in use, weather (BQ1)")

    # ---------------------------------------------------------------- gold.station_daily_flow (BQ2)
    dep = (te.filter(started_at_dock).groupBy(F.col("start_gbfs_station_key").alias("station_key"), "ride_date")
           .agg(F.count("*").alias("departures")))
    ended_at_dock = F.col("end_match_method").isin("station_key", "station_name")
    arr = (te.filter(ended_at_dock).groupBy(F.col("end_gbfs_station_key").alias("station_key"), "ride_date")
           .agg(F.count("*").alias("arrivals")))
    st = stations.filter("is_primary_for_key").select("station_key", "station_id", "station_name", "capacity",
                                                       "lat", "lon", "region_id")
    flow = (dep.join(arr, ["station_key", "ride_date"], "full")
            .fillna(0, ["departures", "arrivals"])
            .join(st, "station_key", "left")
            .join(weather.select("weather_date", "temperature_max_f", "daytime_precip_in", "rain_level", "is_rainy",
                                 "temp_band"), F.col("ride_date") == F.col("weather_date"), "left")
            .drop("weather_date")
            .withColumn("net_outflow", F.col("departures") - F.col("arrivals"))
            .withColumn("net_outflow_per_dock",
                        F.when(F.col("capacity") > 0, F.round(F.col("net_outflow") / F.col("capacity"), 4)))
            .withColumn("turnover_per_dock",
                        F.when(F.col("capacity") > 0,
                               F.round((F.col("departures") + F.col("arrivals")) / F.col("capacity"), 4)))
            .withColumn("is_weekend", F.dayofweek("ride_date").isin(1, 7)))
    n_flow = write_table(flow, "gold.station_daily_flow", partition_col="ride_date", partition_transform="identity",
                         comment="One row per (GBFS station, day): departures, arrivals, net outflow per dock (BQ2)")

    # ---------------------------------------------------------------- gold.join_audit (Step 5)
    used = (te.filter(started_at_dock).select(F.col("start_gbfs_station_key").alias("station_key"))
            .union(te.filter(ended_at_dock).select(F.col("end_gbfs_station_key").alias("station_key"))).distinct())
    audit = audit_rows(te, stations, spark.table("silver.weather_daily"), used)
    audit_df = spark.createDataFrame(audit, "join_name string, side string, outcome string, row_count bigint, "
                                            "distinct_keys bigint, example_keys string")
    write_table(audit_df, "gold.join_audit", comment="Rows on each side of each join that did or did not match")

    # top unmatched codes, to explain join failures
    unmatched = (te.filter("start_match_method = 'unmatched'")
                 .groupBy("start_station_key", "start_station_name").count()
                 .orderBy(F.desc("count")).limit(50).collect())
    write_json("gold_report.json", {
        "gold.trips_enriched": n_te, "gold.daily_ridership_weather": n_daily, "gold.station_daily_flow": n_flow,
        "join_audit": [dict(zip(["join_name", "side", "outcome", "row_count", "distinct_keys", "example_keys"], r))
                       for r in audit],
        "unmatched_start_codes": [r.asDict() for r in unmatched],
        "definitions": {"rainy_day": f"daytime (7am-8pm) precipitation >= {RAIN_LIGHT_IN} in",
                        "heavy_rain": f">= {RAIN_HEAVY_IN} in", "temp_band": "by daily high temperature"},
    })
    for r in audit:
        log(JOB, f"{r[0]:32s} {r[1]:8s} {r[2]:48s} {r[3]:>10,}")
    log(JOB, f"gold.trips_enriched {n_te:,} | gold.daily_ridership_weather {n_daily} | "
             f"gold.station_daily_flow {n_flow:,}")
    spark.stop()
    log(JOB, "done")


if __name__ == "__main__":
    main()
