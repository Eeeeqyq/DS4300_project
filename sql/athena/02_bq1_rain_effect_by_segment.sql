-- BQ1: On weekdays, how much lower is ridership on rainy days than on dry days, by rider type and bike type?
-- Rainy = at least 0.05 in of precipitation between 7am and 8pm (from the hourly weather child table).
WITH d AS (
    SELECT * FROM daily_ridership_weather WHERE NOT is_weekend
),
seg AS (
    SELECT 'all riders'    AS segment, is_rainy, total_trips    AS trips FROM d
    UNION ALL SELECT 'member',         is_rainy, member_trips   FROM d
    UNION ALL SELECT 'casual',         is_rainy, casual_trips   FROM d
    UNION ALL SELECT 'classic bike',   is_rainy, classic_trips  FROM d
    UNION ALL SELECT 'electric bike',  is_rainy, electric_trips FROM d
)
SELECT segment,
       SUM(CASE WHEN NOT is_rainy THEN 1 ELSE 0 END)               AS dry_days,
       SUM(CASE WHEN is_rainy THEN 1 ELSE 0 END)                   AS rainy_days,
       ROUND(AVG(CASE WHEN NOT is_rainy THEN trips END), 0)        AS avg_trips_dry_day,
       ROUND(AVG(CASE WHEN is_rainy THEN trips END), 0)            AS avg_trips_rainy_day,
       ROUND(100.0 * (AVG(CASE WHEN is_rainy THEN trips END)
                      / AVG(CASE WHEN NOT is_rainy THEN trips END) - 1), 1) AS pct_change_on_rainy_days
FROM seg
GROUP BY segment
ORDER BY pct_change_on_rainy_days
