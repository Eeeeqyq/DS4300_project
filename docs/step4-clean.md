# Step 4: Clean into the silver layer

The code is in `jobs/clean_to_silver.py`.

Spark reads the raw files from S3, cleans them, and writes Iceberg tables in
the Glue database `silver`.

## What we cleaned

| Task | What we did |
|---|---|
| Data types | Every column has a fixed type (timestamp, double, int, date, boolean), so Spark never guesses |
| Flatten nested JSON | Station fields like `rental_uris.ios` and the feed info became normal columns |
| Explode arrays | Station `rental_methods` became a child table, and the weather arrays became one row per day and one row per hour |
| Fix join keys | Station codes were trimmed, upper-cased and had accents removed, so `'T32007 '` became `'T32007'` |
| Duplicates | When a `ride_id` appeared twice, we kept the first row and moved the extra one to `silver.trip_duplicates` |
| Bad rows | We kept them and added a flag, for example for rides over 24 hours or with no station |

## Silver tables

| Table | One row is | Rows |
|---|---|---:|
| `silver.trips` | one ride | 1,316,801 |
| `silver.trip_duplicates` | a removed duplicate ride | 81 |
| `silver.stations` | one station | 596 |
| `silver.station_rental_methods` | one payment method at one station | 1,192 |
| `silver.weather_daily` | one day | 91 |
| `silver.weather_hourly` | one hour | 2,184 |

## What we found

We found 81 duplicate trips, almost all on Apr 29-30. Rides that cross into
May show up in both the April and the May files.

The cleaning fixed a trailing space in 319 start codes, 335 end codes and 1
station code.

We kept and flagged 912 rides over 24 hours, 585 rides with no start station
and 2,322 with no end station. Most of the missing stations are e-bikes left
away from a dock.

There were no bad timestamps, no corrupt JSON, and no duplicate stations or
weather days.

The full numbers are in `output/silver_report.json`.
