-- BQ2: How many stations face rebalancing pressure on a typical day (a net change of at least a quarter of their docks), dry vs rainy?
SELECT CASE WHEN is_rainy THEN 'rainy' ELSE 'dry' END                                     AS day_type,
       COUNT(DISTINCT ride_date)                                                         AS days,
       COUNT(*)                                                                          AS station_days,
       SUM(CASE WHEN net_outflow_per_dock >= 0.25 THEN 1 ELSE 0 END)                     AS station_days_emptying,
       SUM(CASE WHEN net_outflow_per_dock <= -0.25 THEN 1 ELSE 0 END)                    AS station_days_filling,
       ROUND(100.0 * SUM(CASE WHEN ABS(net_outflow_per_dock) >= 0.25 THEN 1 ELSE 0 END) / COUNT(*), 1)
                                                                                         AS pct_station_days_under_pressure,
       ROUND(1.0 * SUM(CASE WHEN ABS(net_outflow_per_dock) >= 0.25 THEN 1 ELSE 0 END) / COUNT(DISTINCT ride_date), 1)
                                                                                         AS stations_under_pressure_per_day
FROM station_daily_flow
WHERE capacity > 0
GROUP BY CASE WHEN is_rainy THEN 'rainy' ELSE 'dry' END
ORDER BY day_type
