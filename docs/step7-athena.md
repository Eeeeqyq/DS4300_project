# Step 7: Athena

The code is in `jobs/athena_queries.py` and `sql/athena/*.sql`.

## Glue Data Catalog

Spark writes the tables through Glue, so they are registered as soon as they
are made. The script lists them as proof in `output/glue_catalog.json`.

| Database | Tables |
|---|---|
| `silver` | trips, trip_duplicates, stations, station_rental_methods, weather_daily, weather_hourly |
| `gold` | trips_enriched, daily_ridership_weather, station_daily_flow, join_audit |

## Saved queries

| Query | What it answers |
|---|---|
| `01_bq1_ridership_by_weather` | Q1, trips per day by temperature, rain and weekday/weekend |
| `02_bq1_rain_effect_by_segment` | Q1, how much rain lowers trips for each rider and bike type |
| `03_bq2_stations_losing_bikes` | Q2, stations that empty out most |
| `04_bq2_stations_filling_up` | Q2, stations that fill up most |
| `05_bq2_pressure_dry_vs_rainy` | Q2, how many stations need rebalancing on dry and rainy days |
| `06_join_coverage` | Step 5, join match counts |

The full results are in `output/athena_results.md` and `output/athena/*.csv`.

## Does weather change ridership? (Q1)

Yes. On dry weekdays, warmer days have more trips.

| Daily high | Days | Trips per day |
|---|---:|---:|
| cold (<55F) | 9 | 12,468 |
| cool (55-69F) | 16 | 14,760 |
| warm (70-79F) | 12 | 16,829 |
| hot (80F+) | 14 | 18,760 |

Hot days have about 50% more trips than cold days.

Rain lowers the number of trips on weekdays.

| Group | Change on rainy days |
|---|---:|
| classic bike | -18.4% |
| casual riders | -18.2% |
| all riders | -17.1% |
| members | -16.6% |
| electric bike | -13.7% |

Casual riders drop a little more than members. E-bike riders drop the least,
maybe because a faster ride means less time in the rain. Heavy-rain days have
about half the trips of dry days (7,914 compared to 15,473).

## Which stations need rebalancing? (Q2)

On dry days, the stations that empty out the most for their size are St.
Alphonsus St at Tremont St, Broadway at Central St and Commonwealth Ave at
Fidelis Way.

Ames St at Main St in Kendall fills up the most. It gains about 26 bikes a day
with only 19 docks. Longwood Ave at Binney St and Watermark Seaport come next.
These look like work and hospital areas.

We say a station needs rebalancing on a day when it gains or loses at least a
quarter of its docks.

| Day | Days | Stations needing rebalancing per day |
|---|---:|---:|
| dry | 69 | 167 |
| rainy | 22 | 147 |

On rainy days about 20 fewer stations need rebalancing, because fewer people
ride. The same stations stay at the top of the list, so the rebalancing plan
stays about the same and gets a bit lighter.
