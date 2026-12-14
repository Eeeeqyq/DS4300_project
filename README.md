# DS 4300 Project 2: Bluebikes ELT pipeline

Weather and bike-share demand in Boston, April to June 2026, built as a
medallion ELT pipeline on the class Floci stack (S3, Glue, Athena and RDS
emulated locally) with Spark and Apache Iceberg.

> **Status:** Steps 1-6 (plan, source systems, bronze extract, silver cleaning, gold integration, validation). Step 7 (Athena) comes next.

**Dataset pair 1 (Bike share, Boston)** plus a third dataset:

| Dataset | Source | Join key |
|---|---|---|
| Bluebikes trip history, Apr-Jun 2026 (3 monthly zipped CSVs, 1,316,882 rows) | `https://s3.amazonaws.com/hubway-data/2026{04,05,06}-bluebikes-tripdata.zip` | `start_station_id` / `end_station_id` |
| Bluebikes GBFS `station_information.json` | `https://gbfs.bluebikes.com/gbfs/gbfs.json` (discovery) | `short_name` = trip station id |
| **Third:** Open-Meteo Historical Weather API, Boston, daily + hourly | `https://archive-api.open-meteo.com/v1/archive` (free, no key) | `time` (date) = trip start date |

## Business questions

1. **Weather sensitivity.** How do temperature and rain change daily Bluebikes
   ridership (trips per day and per active dock), and do casual and e-bike
   riders react more strongly than members?
   *(trips: rides and rider type · GBFS: dock capacity · weather: temperature and rain)*
2. **Rebalancing pressure.** Which stations lose or gain the most bikes relative
   to their dock capacity on a typical day, and does rain change how many
   stations need rebalancing?
   *(trips: departures and arrivals · GBFS: capacity, name, location · weather: rainy vs dry)*

## Why Open-Meteo weather as dataset 3?

We picked weather because bike-share demand depends a lot on it, so it
helps us *explain* why ridership changes instead of just describing it.
Without it neither question works: Q1 is literally about weather, and Q2
asks whether rainy days change which stations need rebalancing.

Other reasons:

- **Easy, clean join.** Weather joins to trips on the date
  (`to_date(started_at) = weather_date`), and both are in Boston local time
  (we request `timezone=America/New_York`). In our full test run every trip
  found its day (1,316,801 / 1,316,801) and all 91 days were used.
- **Free and public.** No API key or sign-up (free for non-commercial use),
  so graders can rerun everything without making an account.
- **Good practice for Step 4.** The API returns nested JSON with parallel
  arrays (daily + hourly), which gave us a real reason to flatten and
  explode arrays into child tables: `silver.weather_daily` (91 rows) and
  `silver.weather_hourly` (2,184 rows).
- **Doesn't spam the source.** Only one request per month (3 total), cached
  after the first run and never requested again.
- **Hourly data = better "rainy day" definition.** In Step 5 we count rain
  during riding hours (7am-8pm) instead of the daily total, so a storm at
  3am doesn't make the whole day "rainy".

**What else we looked at:** NOAA station data (Logan Airport) needs an API
token. MBTA stations or Census data would need location matching (distance
or point-in-polygon), which is a lot harder than joining on a date.

**Limitations:** it's a single weather point for all of Boston, so every
station gets the same weather on a given day. And with only 91 days, some
combinations (like cold + heavy rain) only happen on 1-2 days, so those
averages are shaky.

## Run it

Needs Docker Desktop (about 6 GB of memory) and internet access on the first
run. No API keys and no AWS account.

```bash
docker compose up --build
```

This bootstraps the source systems (Step 2), then the `spark-iceberg`
container runs the extract (Step 3), the cleaning (Step 4), the joins (Step 5) and the validation (Step 6), then keeps Jupyter Lab up at
http://localhost:8888. Watch for `[pipeline] ALL STEPS SUCCEEDED`:

```bash
docker logs -f sources          # Step 2, ends with "[sources] done"
docker logs -f spark-iceberg    # Steps 3-6, ends with "[pipeline] ALL STEPS SUCCEEDED"
```

The first run takes about 10 minutes (image build, ~55 MB of downloads,
loading 1.3M rows). Reruns use the cache in `data/downloads/` and are safe.
Rerun only the pipeline with
`docker exec spark-iceberg sh /home/iceberg/jobs/run_pipeline.sh`.
Start fresh with `docker compose down -v`.

### Data access

The `sources` container downloads each dataset from its public source on the
first run and caches it in `data/downloads/` (git-ignored), one request per
file: 3 trip zips, 1 GBFS discovery + 1 station file, 3 Open-Meteo requests.
The GBFS feed is live, so the first snapshot is kept and reused to make reruns
reproducible.

## Pipeline

| Step | Code | What it does |
|---|---|---|
| 2 Source systems | `sources/bootstrap_sources.py`, `sources/schema.sql` | Trips -> **RDS PostgreSQL** (`bluebikes-db`, table `trips`; `load_log` makes reloads skip). GBFS stations -> **MongoDB** `bluebikes.stations` (one document per station). Weather -> **MongoDB** `weather.open_meteo_boston` (one document per monthly response). Baseline counts -> `output/baseline_counts.json` |
| 3 Bronze | `jobs/extract_to_raw.py` | Postgres `COPY` and MongoDB documents, unchanged, to `s3://bluebikes-lake/raw/<dataset>/<date_loaded>/` as `trips.csv.gz`, `stations.jsonl`, `weather.jsonl` plus `_manifest.json`. Counts are checked against the source and the Step 2 baseline. A same-day rerun replaces that day's folder, so nothing is duplicated. |
| 4 Silver | `jobs/clean_to_silver.py` | Explicit schemas and types; `rental_uris` and `_feed` flattened; `rental_methods` and the weather arrays exploded into child tables; station codes trimmed, upper-cased, diacritics removed; duplicate `ride_id`s removed (kept in `silver.trip_duplicates`). 6 Iceberg tables in Glue database `silver`. Report -> `output/silver_report.json` |
| 5 Gold | `jobs/build_gold.py` | Left joins trips -> stations (by code, then by name) -> weather (by date). 4 Iceberg tables in Glue database `gold`. Report -> `output/gold_report.json` |
| 6 Validation | `jobs/validate.py`, `jobs/trace_records.py` | Raw -> clean -> curated row counts, null and uniqueness checks on join keys, and a trace of three rides through every layer. Fails the pipeline if a hard check fails. `output/validation_report.md`, `output/record_traces.md` |

**Why these source systems:** the trips are flat, tabular CSV rows, so they go
in a relational database (Postgres). The GBFS feed and the Open-Meteo
responses are nested JSON, so they are stored as documents in MongoDB.

### Curated tables: what one row means

| Table | One row is | Question |
|---|---|---|
| `gold.trips_enriched` | one ride, with both stations' GBFS attributes and its start day's weather | both |
| `gold.daily_ridership_weather` | one calendar day: trips by rider and bike type, docks in use, weather | BQ1 |
| `gold.station_daily_flow` | one GBFS station on one day: departures, arrivals, net outflow per dock, weather | BQ2 |
| `gold.join_audit` | one join side and outcome (matched / unmatched / no station recorded) with counts | Step 5 |

Definitions: a **rainy** day has at least 0.05 in of precipitation between
7am and 8pm (from the hourly weather); **heavy rain** is 0.25 in or more.
Temperature bands use the daily high. `net_outflow_per_dock` =
(departures - arrivals) / capacity; positive means the station empties out.

### Join results (from our full test run)

| Join | Matched | Didn't match | Why we think it failed |
|---|---:|---:|---|
| trip start station -> GBFS | 1,261,172 | 55,044 unmatched (37 codes) + 585 with no station | The GBFS feed is a *current* snapshot, so stations that were removed, moved or renumbered since spring aren't in it (top ones: A32046 Canal St at Causeway St, B32000 Newbury St at Hereford St). The 585 are e-bikes picked up away from a dock. |
| trip end station -> GBFS | 1,259,197 (120 of them by name) | 55,420 unmatched (same 37 codes) + 2,184 with no station | Same reason; e-bikes can also be left away from a dock. |
| GBFS stations -> trips | 567 | 29 stations with no trips | Probably new stations added after June 2026. |
| trip date -> weather | 1,316,801 | 0 | Clean date join, all 91 days used. |

Unmatched trips are kept in `gold.trips_enriched` (left joins), but left out of
the station-level numbers.

### Validation (from our full test run)

All 27 checks passed (`output/validation_report.md`).

**Row counts, raw -> clean -> curated:**

| Dataset | Raw | Clean | Why they differ |
|---|---:|---:|---|
| Trips | 1,316,882 | 1,316,801 | 81 duplicate `ride_id` rows removed (rides crossing Apr 30 -> May 1 appear in both monthly files) |
| GBFS stations | 596 | 596 | no change; child table `station_rental_methods` has 1,192 rows |
| Weather | 3 documents | 91 days / 2,184 hours | each monthly document is exploded into days and hours |

| Curated table | Rows | Check |
|---|---:|---|
| `gold.trips_enriched` | 1,316,801 | same as `silver.trips`, so the left joins didn't duplicate any rows |
| `gold.daily_ridership_weather` | 91 | one per day; total trips add up to 1,316,801 |
| `gold.station_daily_flow` | 49,661 | departures add up to the 1,261,172 trips that start at a known station |

**Join keys:** no nulls in `ride_id`, `ride_date` or `(station_key, ride_date)`,
and they are unique where they should be (one row per ride, per day, per
station-day). Every day has weather and every station-day has a capacity.
The 585 trips with no start station are expected (dockless e-bikes) and
are reported but not treated as errors.

**Record traces** (`output/record_traces.md`): three rides followed by hand
from Postgres -> S3 raw -> `silver.trips` -> `gold.trips_enriched` -> the
daily and station aggregates they are counted in:

1. a station code with a trailing space in the source that normalization fixes
2. a trip whose end station had no code and was matched by station name
3. a casual classic-bike trip on a rainy day, matched by code at both ends

Each trace shows the SQL to re-check it by hand.

## Looking around

| What | Where |
|---|---|
| Jupyter (Spark SQL against Glue: `%%sql SELECT * FROM gold.station_daily_flow LIMIT 5`) | http://localhost:8888 |
| Floci console (buckets, Glue) | http://localhost:4566/_floci/ui |
| MongoDB (Compass or `mongosh`) | `mongodb://localhost:27018` |
| Raw files | `docker exec spark-iceberg aws s3 ls s3://bluebikes-lake/raw/ --recursive` |
| Reports (counts, manifests, silver/gold reports, validation, traces) | `output/` |

## Repository layout

```
docker-compose.yaml   floci + mongo + sources + spark-iceberg
sources/              Step 2 bootstrap container
spark/                spark-iceberg image (+ psycopg, pymongo)
init/                 buckets and Glue databases
jobs/                 Steps 3-6 and run_pipeline.sh
output/               reports written by the pipeline (git-ignored)
data/                 download cache (git-ignored)
```
