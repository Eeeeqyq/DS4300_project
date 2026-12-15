# Step 3: Extract to the bronze layer

The code is in `jobs/extract_to_raw.py`.

## What it does

The script copies each dataset from its source system to S3 without changing
anything.

```
s3://bluebikes-lake/raw/trips/<date_loaded>/trips.csv.gz
s3://bluebikes-lake/raw/stations/<date_loaded>/stations.jsonl
s3://bluebikes-lake/raw/weather/<date_loaded>/weather.jsonl
```

The trips come out of Postgres with `COPY` as a gzipped CSV. Each MongoDB
document for the stations and the weather becomes one line of JSON. Every
folder also gets a `_manifest.json`, and a copy goes to `output/manifests/`.

## Manifests (from our run on 2026-12-14)

| Dataset | Source system | File | Size | Rows | Extract time (UTC) |
|---|---|---|---:|---:|---|
| trips | RDS Postgres `bluebikes.public.trips` | trips.csv.gz | 49.8 MB | 1,316,882 | 23:30:36 - 23:30:45 |
| stations | MongoDB `bluebikes.stations` | stations.jsonl | 499 KB | 596 | 23:30:45 |
| weather | MongoDB `weather.open_meteo_boston` | weather.jsonl | 115 KB | 3 | 23:30:45 |

## Counts match Step 2

| Dataset | Step 2 baseline | In source at extract | In S3 file | Match |
|---|---:|---:|---:|---|
| trips | 1,316,882 | 1,316,882 | 1,316,882 | yes |
| stations | 596 | 596 | 596 | yes |
| weather | 3 | 3 | 3 | yes |

The step fails on purpose if any of these don't match.

## Safe to run twice

Before uploading, the script deletes today's folder for that dataset and then
writes it again. Running it twice on the same day leaves one copy of each file.
