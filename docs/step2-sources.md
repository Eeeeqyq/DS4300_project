# Step 2: Source systems

The code is in `sources/bootstrap_sources.py` and `sources/schema.sql`.

## Where each dataset goes

| Dataset | Source system | Why |
|---|---|---|
| Trips | **PostgreSQL** (RDS, emulated by Floci), table `trips` | The CSV is flat rows and columns, which fits a relational database |
| Stations | **MongoDB**, `bluebikes.stations` | The feed is nested JSON with objects and arrays, which fits a document store |
| Weather | **MongoDB**, `weather.open_meteo_boston` | Each API response is nested JSON with arrays |

We put the weather in MongoDB too because it is JSON like the stations, so we
didn't need a third database.

## How it loads

1. Each file is downloaded once and kept in `data/downloads/`, and reruns use the saved copy.
2. Each monthly trip CSV is loaded into Postgres with `COPY`, and the row count
   is checked against the CSV. A `load_log` table remembers which files are
   done, so a rerun skips them.
3. Each station becomes one MongoDB document.
4. Each month of weather becomes one MongoDB document.
5. The counts are saved to `output/baseline_counts.json`.

## Baseline counts

| Dataset | Count |
|---|---:|
| Trips | 1,316,882 rows |
| - April | 368,431 |
| - May | 432,675 |
| - June | 515,776 |
| Stations | 596 documents |
| Weather | 3 documents (91 days and 2,184 hours inside) |
