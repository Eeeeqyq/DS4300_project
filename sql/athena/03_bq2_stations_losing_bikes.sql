-- BQ2: Which stations lose the most bikes relative to their dock count on a typical day, and does rain change that?
-- net_outflow_per_dock = (departures - arrivals) / capacity for one station on one day. Positive = station empties.
SELECT station_name,
       station_key,
       capacity,
       COUNT(*)                                                              AS active_days,
       ROUND(AVG(net_outflow), 1)                                            AS avg_net_bikes_lost_per_day,
       ROUND(AVG(CASE WHEN NOT is_rainy THEN net_outflow_per_dock END), 3)   AS dry_day_net_outflow_per_dock,
       ROUND(AVG(CASE WHEN is_rainy THEN net_outflow_per_dock END), 3)       AS rainy_day_net_outflow_per_dock,
       ROUND(AVG(turnover_per_dock), 2)                                      AS avg_turnover_per_dock
FROM station_daily_flow
WHERE capacity > 0
GROUP BY station_name, station_key, capacity
HAVING COUNT(*) >= 60
ORDER BY dry_day_net_outflow_per_dock DESC
LIMIT 15
