# Step 1: Plan

## Datasets

We used dataset pair 1 (Bike share, Boston) and added Boston weather as the
third dataset.

| # | Dataset | What it gives us | Source |
|---|---|---|---|
| 1 | Bluebikes trip history (Apr-Jun 2026) | One row per bike ride, with times, stations, bike type and rider type | https://s3.amazonaws.com/hubway-data/ |
| 2 | Bluebikes GBFS `station_information.json` | One entry per station, with its name, location and number of docks | https://gbfs.bluebikes.com/gbfs/gbfs.json |
| 3 | Open-Meteo Historical Weather (Boston) | Daily and hourly temperature, rain and wind | https://archive-api.open-meteo.com/v1/archive |

## Join keys

```
trips.start_station_id / end_station_id  =  stations.short_name
to_date(trips.started_at)                =  weather date
```

The trips sit in the middle, and the stations and the weather each join to them.

## Why the bike share pair

It is real data about Boston, with 1.3 million rides from April to June 2026,
so the pipeline works at a realistic size. Both Bluebikes sources are public
and need no API key, so graders can rerun everything. The station ID join
needed real cleaning, since 319 start codes and 335 end codes had trailing
spaces that would have broken the join. The GBFS feed is nested JSON, which
gave us practice flattening objects and exploding arrays into child tables.
Trips and stations also fit two different source systems, a relational
database and a document store.

## Why weather

Bike riding depends a lot on the weather, so adding it helps explain why
ridership goes up or down. It joins to the trips on the date, and both sides
use Boston local time. The API is free and needs no key, and we only send 3
requests (one per month).

## Business questions

1. How do temperature and rain change daily ridership, and do casual riders and
   e-bike riders react more than members?
2. Which stations lose or gain the most bikes compared to their number of docks,
   and does rain change how many stations need rebalancing?

Each question needs all three datasets. The trips give us the rides, the
stations give us the dock counts, and the weather gives us the conditions.

## Pipeline plan

```
download -> Postgres / MongoDB -> S3 raw (bronze) -> silver tables -> gold tables -> Athena
            (Step 2)              (Step 3)           (Step 4)         (Step 5)       (Step 7)
```

The whole thing runs with `docker compose up --build`. Step 6 checks the
counts and keys along the way.
