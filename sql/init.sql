CREATE TABLE measurements (
    event_id text PRIMARY KEY,
    sensor_id text NOT NULL,
    event_time timestamptz NOT NULL,
    temperature_c numeric(6,2) NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE latest_readings (
    sensor_id text PRIMARY KEY,
    event_id text NOT NULL REFERENCES measurements(event_id),
    event_time timestamptz NOT NULL,
    temperature_c numeric(6,2) NOT NULL
);

CREATE TABLE daily_report (
    sensor_id text NOT NULL,
    day_utc date NOT NULL,
    sample_count bigint NOT NULL,
    avg_temperature_c numeric(6,2) NOT NULL,
    PRIMARY KEY (sensor_id, day_utc)
);
