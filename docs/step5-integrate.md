# Step 5: Join into the gold layer

The code is in `jobs/build_gold.py`.

## How we join

All joins are left joins from the trips, so no ride gets lost.

1. The trip's station code joins to the station's `short_name`. If that finds
   nothing, we try the station name.
2. The trip's date joins to the weather date.

## Join results

| Join | Matched | Not matched | Why we think so |
|---|---:|---|---|
| Trip start -> station | 1,261,172 | 55,044 (37 codes) + 585 with no station | The station feed is from today, so stations removed or renumbered since spring are missing. The 585 are e-bikes picked up away from a dock. |
| Trip end -> station | 1,259,197 (120 by name) | 55,420 (same 37 codes) + 2,184 with no station | Same reason, and e-bikes can also be left away from a dock |
| Station -> trips | 567 | 29 stations with no trips | These are probably new stations added after June |
| Trip date -> weather | 1,316,801 | 0 | Every day matched |

The codes missing most often were A32046 (Canal St at Causeway St) and B32000
(Newbury St at Hereford St).

## Gold tables

| Table | One row is | Rows | Used for |
|---|---|---:|---|
| `gold.trips_enriched` | one ride, with its stations and that day's weather | 1,316,801 | both questions |
| `gold.daily_ridership_weather` | one day, with trip counts by rider and bike type, docks in use and weather | 91 | Question 1 |
| `gold.station_daily_flow` | one station on one day, with bikes out, bikes in and net change per dock | 49,661 | Question 2 |
| `gold.join_audit` | one join result (matched or not) with counts | 13 | this page |

## Definitions

| Term | Meaning |
|---|---|
| Rainy day | at least 0.05 in of rain between 7am and 8pm |
| Heavy rain | 0.25 in or more in those hours |
| Temperature band | based on the daily high (cold <55F, cool 55-69F, warm 70-79F, hot 80F+) |
| Net outflow per dock | (bikes out - bikes in) / docks, where a positive number means the station empties out |
