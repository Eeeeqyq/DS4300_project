# Step 6: Validation

The code is in `jobs/validate.py` and `jobs/trace_records.py`.

The pipeline stops if a check fails. In our run all 27 checks passed (see
`output/validation_report.md`).

## Row counts from raw to clean to curated

| Dataset | Raw | Clean | Why different |
|---|---:|---:|---|
| Trips | 1,316,882 | 1,316,801 | 81 duplicates removed |
| Stations | 596 | 596 | no change |
| Weather | 3 documents | 91 days / 2,184 hours | each month is split into days and hours |

| Gold table | Rows | Check |
|---|---:|---|
| `gold.trips_enriched` | 1,316,801 | same as `silver.trips`, so the joins didn't add or lose rows |
| `gold.daily_ridership_weather` | 91 | one per day, and the trips add up to 1,316,801 |
| `gold.station_daily_flow` | 49,661 | bikes out add up to the 1,261,172 trips from a known station |

## Join key checks

There are no empty values in `ride_id`, `ride_date` or `(station_key, ride_date)`.
Each table has one row per ride, per day, or per station per day, with no
duplicates. Every day has weather, and every station-day has a dock count.

## Three traced records

We followed three rides from Postgres to S3 raw, then to `silver.trips`, then
to `gold.trips_enriched`, and into the daily and station tables.

| # | Ride | Why we picked it |
|---|---|---|
| 1 | `006F088FB9D45D45` | Its station code had a trailing space that the cleaning fixed |
| 2 | `0004392C45FEF152` | Its end station had no code, so it was matched by name |
| 3 | `00004FF34F0663CC` | A casual rider on a classic bike on a rainy day |

`output/record_traces.md` shows each one layer by layer, with SQL to check it
by hand.

## Runs with docker compose up

`docker compose up --build` runs everything. It sets up the source systems,
then runs Steps 3 to 7, and ends with `[pipeline] ALL STEPS SUCCEEDED`.
