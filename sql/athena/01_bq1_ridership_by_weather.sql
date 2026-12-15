-- BQ1: How do temperature and rain change daily Bluebikes ridership, and do casual riders react more than members?
-- Average trips per day for each daily-high temperature band and daytime rain level, weekdays and weekends apart.
SELECT temp_band,
       rain_level,
       CASE WHEN is_weekend THEN 'weekend' ELSE 'weekday' END AS day_type,
       COUNT(*)                              AS days,
       ROUND(AVG(total_trips), 0)            AS avg_trips_per_day,
       ROUND(AVG(member_trips), 0)           AS avg_member_trips,
       ROUND(AVG(casual_trips), 0)           AS avg_casual_trips,
       ROUND(AVG(casual_share) * 100, 1)     AS casual_share_pct,
       ROUND(AVG(trips_per_active_dock), 2)  AS avg_trips_per_dock
FROM daily_ridership_weather
GROUP BY temp_band, rain_level, CASE WHEN is_weekend THEN 'weekend' ELSE 'weekday' END
ORDER BY temp_band, rain_level, day_type
