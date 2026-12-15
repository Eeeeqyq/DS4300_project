# DS 4300 Project 2: Bluebikes ELT pipeline

Weather and bike-share demand in Boston, April to June 2026, built as a
medallion ELT pipeline on the class Floci stack (S3, Glue, Athena and RDS
emulated locally) with Spark and Apache Iceberg.

We used dataset pair 1 (Bike share, Boston) and added a third dataset.

| Dataset | Source | Join key |
|---|---|---|
| Bluebikes trip history, Apr-Jun 2026 (3 monthly zipped CSVs, 1,316,882 rows) | `https://s3.amazonaws.com/hubway-data/2026{04,05,06}-bluebikes-tripdata.zip` | `start_station_id` / `end_station_id` |
| Bluebikes GBFS `station_information.json` | `https://gbfs.bluebikes.com/gbfs/gbfs.json` (discovery) | `short_name` = trip station id |
| Open-Meteo Historical Weather API (our third dataset), Boston, daily + hourly | `https://archive-api.open-meteo.com/v1/archive` (free, no key) | `time` (date) = trip start date |

## Business questions

1. How do temperature and rain change daily Bluebikes ridership (trips per
   day and per active dock), and do casual and e-bike riders react more
   strongly than members? This uses the rides and rider types from the trips,
   the dock counts from GBFS, and the temperature and rain from the weather.
2. Which stations lose or gain the most bikes compared to their dock count on
   a typical day, and does rain change how many stations need rebalancing?
   This uses the departures and arrivals from the trips, the capacity and
   location from GBFS, and rainy or dry days from the weather.

## Docs for each step

Each step of the assignment has a short write-up with our numbers.

| Step | Doc |
|---|---|
| 1 Plan | [docs/step1-plan.md](docs/step1-plan.md) |
| 2 Source systems | [docs/step2-sources.md](docs/step2-sources.md) |
| 3 Extract (bronze) | [docs/step3-extract.md](docs/step3-extract.md) |
| 4 Clean (silver) | [docs/step4-clean.md](docs/step4-clean.md) |
| 5 Join (gold) | [docs/step5-integrate.md](docs/step5-integrate.md) |
| 6 Validation | [docs/step6-validation.md](docs/step6-validation.md) |
| 7 Athena | [docs/step7-athena.md](docs/step7-athena.md) |

## Why the bike share pair?

It is real data about Boston, with 1.3 million rides from April to June 2026,
so the pipeline works at a realistic size. Both Bluebikes sources are public
and need no API key, so graders can rerun everything. The station ID join
needed real cleaning, since 319 start codes and 335 end codes had trailing
spaces that would have broken the join. The GBFS feed is nested JSON, which
gave us practice flattening objects and exploding arrays into child tables.

## Why Open-Meteo weather as dataset 3?

We picked weather because bike-share demand depends a lot on it, so it
helps us explain why ridership goes up and down. Both questions need it. Q1
is about weather directly, and Q2 asks whether rainy days change which
stations need rebalancing.

We had a few other reasons too.

- Weather joins to the trips on the date (`to_date(started_at) = weather_date`),
  and both use Boston local time (we request `timezone=America/New_York`). In
  our full test run every trip found its day (1,316,801 / 1,316,801) and all
  91 days were used.
- The API is free and public with no key or sign-up (for non-commercial use),
  so graders can rerun everything without making an account.
- The API returns nested JSON with parallel daily and hourly arrays. That gave
  us a real reason to flatten JSON and explode arrays into child tables in
  Step 4, which made `silver.weather_daily` (91 rows) and
  `silver.weather_hourly` (2,184 rows).
- We only send one request per month (3 in total). The responses are saved
  after the first run and never requested again.
- The hourly data lets Step 5 count only the rain during riding hours
  (7am-8pm), so a storm at 3am doesn't make the whole day count as rainy.

We also looked at NOAA station data from Logan Airport, which needs an API
token. MBTA stations or Census data would need location matching (distance
or point-in-polygon), which is a lot harder than joining on a date.

The weather has some limits. It comes from a single point for all of Boston,
so every station gets the same weather on a given day. With only 91 days,
some combinations (like cold with heavy rain) only happen on 1-2 days, so
those averages are shaky.

## Run it

Needs Docker Desktop (about 6 GB of memory) and internet access on the first
run. No API keys and no AWS account.

```bash
docker compose up --build
```

This bootstraps the source systems (Step 2), then the `spark-iceberg`
container runs the extract (Step 3), the cleaning (Step 4), the joins (Step 5), the validation (Step 6) and the Athena queries (Step 7), then keeps Jupyter Lab up at
http://localhost:8888. Watch for `[pipeline] ALL STEPS SUCCEEDED`:

```bash
docker logs -f sources          # Step 2, ends with "[sources] done"
docker logs -f spark-iceberg    # Steps 3-7, ends with "[pipeline] ALL STEPS SUCCEEDED"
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
| 7 Athena | `jobs/athena_queries.py`, `sql/athena/*.sql` | Lists the tables registered in the Glue Data Catalog, saves each SQL file as an Athena saved query in `gold`, runs it, and writes `output/athena/*.csv` and `output/athena_results.md`. |

We put the trips in a relational database (Postgres) because they are flat,
tabular CSV rows. The GBFS feed and the Open-Meteo
responses are nested JSON, so they are stored as documents in MongoDB.

### What one row means in each curated table

| Table | One row is | Question |
|---|---|---|
| `gold.trips_enriched` | one ride, with both stations' GBFS attributes and its start day's weather | both |
| `gold.daily_ridership_weather` | one calendar day: trips by rider and bike type, docks in use, weather | BQ1 |
| `gold.station_daily_flow` | one GBFS station on one day: departures, arrivals, net outflow per dock, weather | BQ2 |
| `gold.join_audit` | one join side and outcome (matched / unmatched / no station recorded) with counts | Step 5 |

A rainy day has at least 0.05 in of precipitation between 7am and 8pm (from
the hourly weather), and heavy rain means 0.25 in or more. Temperature bands
use the daily high. `net_outflow_per_dock` is (departures - arrivals) /
capacity, and a positive number means the station empties out.

### Join results (from our full test run)

| Join | Matched | Didn't match | Why we think it failed |
|---|---:|---:|---|
| trip start station -> GBFS | 1,261,172 | 55,044 unmatched (37 codes) + 585 with no station | The GBFS feed is a snapshot from today, so stations that were removed, moved or renumbered since spring are missing from it. The top ones are A32046 Canal St at Causeway St and B32000 Newbury St at Hereford St. The 585 are e-bikes picked up away from a dock. |
| trip end station -> GBFS | 1,259,197 (120 of them by name) | 55,420 unmatched (same 37 codes) + 2,184 with no station | Same reason, and e-bikes can also be left away from a dock. |
| GBFS stations -> trips | 567 | 29 stations with no trips | Probably new stations added after June 2026. |
| trip date -> weather | 1,316,801 | 0 | Every trip found its day, and all 91 days were used. |

Unmatched trips stay in `gold.trips_enriched` because of the left joins. The
station-level numbers leave them out.

### Validation (from our full test run)

All 27 checks passed (see `output/validation_report.md`). The row counts from raw to clean to curated are below.

| Dataset | Raw | Clean | Why they differ |
|---|---:|---:|---|
| Trips | 1,316,882 | 1,316,801 | 81 duplicate `ride_id` rows removed (rides crossing Apr 30 -> May 1 appear in both monthly files) |
| GBFS stations | 596 | 596 | no change, and the child table `station_rental_methods` has 1,192 rows |
| Weather | 3 documents | 91 days / 2,184 hours | each monthly document is exploded into days and hours |

| Curated table | Rows | Check |
|---|---:|---|
| `gold.trips_enriched` | 1,316,801 | same as `silver.trips`, so the left joins didn't duplicate any rows |
| `gold.daily_ridership_weather` | 91 | one per day, and the trips add up to 1,316,801 |
| `gold.station_daily_flow` | 49,661 | departures add up to the 1,261,172 trips that start at a known station |

The join keys `ride_id`, `ride_date` and `(station_key, ride_date)` have no
nulls, and each table has one row per ride, per day or per station-day. Every
day has weather and every station-day has a capacity. The 585 trips with no
start station come from dockless e-bikes, so the check reports them without
counting them as errors.

We traced three rides by hand from Postgres to S3 raw, then to `silver.trips`
and `gold.trips_enriched`, and into the daily and station tables they are
counted in (see `output/record_traces.md`).

1. a station code with a trailing space in the source that normalization fixes
2. a trip whose end station had no code and was matched by station name
3. a casual classic-bike trip on a rainy day, matched by code at both ends

Each trace shows the SQL to re-check it by hand.

## Answering the business questions (Step 7)

The silver and gold tables are registered in the Glue Data Catalog as soon as
Spark creates them, because Spark writes through Glue's Iceberg catalog.
`athena_queries.py` lists them as proof in `output/glue_catalog.json`. We made
6 Athena saved queries in `sql/athena/`, and the full results are in
`output/athena_results.md`.

| Saved query | Question |
|---|---|
| `01_bq1_ridership_by_weather` | BQ1, average trips per day by temperature band, rain level and weekday/weekend |
| `02_bq1_rain_effect_by_segment` | BQ1, % change on rainy weekdays for each rider type and bike type |
| `03_bq2_stations_losing_bikes` | BQ2, stations that empty out the most per dock |
| `04_bq2_stations_filling_up` | BQ2, stations that fill up the most per dock |
| `05_bq2_pressure_dry_vs_rainy` | BQ2, how many stations need rebalancing on dry and rainy days |
| `06_join_coverage` | Step 5, join match counts |

### Does weather change ridership? (BQ1)

Yes, a lot. On dry weekdays, ridership goes up steadily with temperature.

| Dry weekdays | Days | Avg trips/day | Trips per active dock |
|---|---:|---:|---:|
| cold (<55F) | 9 | 12,468 | 1.29 |
| cool (55-69F) | 16 | 14,760 | 1.50 |
| warm (70-79F) | 12 | 16,829 | 1.66 |
| hot (80F+) | 14 | 18,760 | 1.83 |

Hot days have about 50% more trips than cold days. Rain pulls it back down,
and ridership drops on rainy weekdays (14 rainy days compared to 51 dry ones).

| Segment | Dry weekday | Rainy weekday | Change |
|---|---:|---:|---:|
| classic bike | 11,401 | 9,298 | **-18.4%** |
| casual riders | 4,562 | 3,730 | **-18.2%** |
| all riders | 15,940 | 13,217 | -17.1% |
| members | 11,378 | 9,487 | -16.6% |
| electric bike | 4,540 | 3,919 | **-13.7%** |

Casual riders react a little more than members (-18.2% compared to -16.6%).
E-bike riders react less than classic-bike riders (-13.7% compared to -18.4%),
maybe because a faster ride means less time in the rain. Casual riders depend
much more on the weather and the weekend. Their share goes from about 24% on
cold dry weekdays to about 45% on warm or hot dry weekends. Weekends with heavy
rain are the worst, and cold or cool weekends with heavy rain only had about
5,100-5,800 trips.

### Which stations need rebalancing, and does rain change it? (BQ2)

On a dry day, the stations that lose the most bikes per dock are St.
Alphonsus St at Tremont St (0.55 of its 18 docks per day), Broadway at Central
St (0.41) and Commonwealth Ave at Fidelis Way (0.40). MIT at Mass Ave loses the
most bikes in total (10.7 a day).

Ames St at Main St in Kendall fills up the most. It gains about 26 bikes a day
on only 19 docks, which is 1.49 docks' worth every dry day. Longwood Ave at
Binney St (0.81) and Watermark Seaport (0.45) come next. These look like
commute destinations (offices and hospitals) that fill up in the morning.

Rain lowers the pressure a bit. We counted a station-day as under pressure
when it gained or lost at least a quarter of its docks.

| Day type | Days | % station-days under pressure | Stations under pressure per day |
|---|---:|---:|---:|
| dry | 69 | 30.4% | 167 |
| rainy | 22 | 27.4% | 147 |

On rainy days about 20 fewer stations need rebalancing, since fewer people
ride. The same stations still top the list with smaller numbers, for example
Ames St goes from -1.49 to -0.98 per dock. The rebalancing plan stays about
the same on rainy days and gets a bit lighter.

## Looking around

| What | Where |
|---|---|
| Jupyter (Spark SQL against Glue: `%%sql SELECT * FROM gold.station_daily_flow LIMIT 5`) | http://localhost:8888 |
| Athena saved queries | `docker exec spark-iceberg aws athena list-named-queries` |
| Floci console (buckets, Glue) | http://localhost:4566/_floci/ui |
| MongoDB (Compass or `mongosh`) | `mongodb://localhost:27018` |
| Raw files | `docker exec spark-iceberg aws s3 ls s3://bluebikes-lake/raw/ --recursive` |
| Reports (counts, manifests, silver/gold reports, validation, traces, Athena results) | `output/` |

## Repository layout

```
docker-compose.yaml   floci + mongo + sources + spark-iceberg
sources/              Step 2 bootstrap container
spark/                spark-iceberg image (+ psycopg, pymongo)
init/                 buckets and Glue databases
jobs/                 Steps 3-7 and run_pipeline.sh
sql/athena/           Athena saved queries
docs/                 one write-up per step
charts/               make_charts.py turns the Athena results into the two charts (needs matplotlib)
output/               reports written by the pipeline (git-ignored)
data/                 download cache (git-ignored)
```
