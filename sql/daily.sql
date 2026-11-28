INSERT INTO daily_report (sensor_id, day_utc, sample_count, avg_temperature_c)
SELECT sensor_id, (event_time AT TIME ZONE 'UTC')::date, count(*), avg(temperature_c)
FROM measurements
GROUP BY sensor_id, (event_time AT TIME ZONE 'UTC')::date
ON CONFLICT (sensor_id, day_utc) DO UPDATE
SET sample_count = EXCLUDED.sample_count, avg_temperature_c = EXCLUDED.avg_temperature_c;
