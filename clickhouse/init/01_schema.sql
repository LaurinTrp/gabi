-- GABI analytical store. Applied on first empty ClickHouse volume, or via:
--   curl -u gabi:change_me 'http://127.0.0.1:8123/' --data-binary @clickhouse/init/01_schema.sql

CREATE DATABASE IF NOT EXISTS gabi;

CREATE TABLE IF NOT EXISTS gabi.iris_stops
(
    source String,
    fetched_at DateTime64(3, 'Europe/Berlin'),
    station_eva String,
    station_name String,
    role LowCardinality(String),
    latitude Float64,
    longitude Float64,
    stop_id String,
    category Nullable(String),
    number Nullable(String),
    line Nullable(String),
    event LowCardinality(String),
    planned_time Nullable(DateTime('Europe/Berlin')),
    changed_time Nullable(DateTime('Europe/Berlin')),
    delay_min Nullable(Int32),
    planned_platform Nullable(String),
    changed_platform Nullable(String),
    status Nullable(String),
    cancelled UInt8,
    hidden UInt8,
    origin Nullable(String),
    destination Nullable(String),
    kafka_partition Int32,
    kafka_offset Int64,
    ingested_at DateTime64(3, 'Europe/Berlin') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(coalesce(planned_time, fetched_at))
ORDER BY (station_eva, stop_id, event, coalesce(planned_time, fetched_at));

CREATE TABLE IF NOT EXISTS gabi.weather_observations
(
    source String,
    fetched_at DateTime64(3, 'Europe/Berlin'),
    station_eva String,
    station_name String,
    role LowCardinality(String),
    latitude Float64,
    longitude Float64,
    observation_time DateTime('Europe/Berlin'),
    temperature_c Nullable(Float64),
    relative_humidity_pct Nullable(Float64),
    precipitation_mm Nullable(Float64),
    rain_mm Nullable(Float64),
    snowfall_cm Nullable(Float64),
    weather_code Nullable(Int32),
    cloud_cover_pct Nullable(Float64),
    wind_speed_kmh Nullable(Float64),
    wind_direction_deg Nullable(Float64),
    wind_gusts_kmh Nullable(Float64),
    visibility_m Nullable(Float64),
    kafka_partition Int32,
    kafka_offset Int64,
    ingested_at DateTime64(3, 'Europe/Berlin') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(observation_time)
ORDER BY (station_eva, observation_time);

CREATE TABLE IF NOT EXISTS gabi.delay_weather_fact
(
    station_eva String,
    station_name String,
    role LowCardinality(String),
    stop_id String,
    event LowCardinality(String),
    line Nullable(String),
    planned_time Nullable(DateTime('Europe/Berlin')),
    changed_time Nullable(DateTime('Europe/Berlin')),
    event_time DateTime('Europe/Berlin'),
    delay_min Nullable(Int32),
    cancelled UInt8,
    observation_time DateTime('Europe/Berlin'),
    temperature_c Nullable(Float64),
    precipitation_mm Nullable(Float64),
    rain_mm Nullable(Float64),
    snowfall_cm Nullable(Float64),
    weather_code Nullable(Int32),
    wind_speed_kmh Nullable(Float64),
    wind_gusts_kmh Nullable(Float64),
    visibility_m Nullable(Float64),
    weather_offset_min Int32,
    batch_id Int64,
    computed_at DateTime64(3, 'Europe/Berlin') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (station_eva, event_time, stop_id, event);

CREATE TABLE IF NOT EXISTS gabi.dq_metrics
(
    batch_id Int64,
    checked_at DateTime64(3, 'Europe/Berlin') DEFAULT now64(3),
    metric LowCardinality(String),
    value Float64,
    details String DEFAULT ''
)
ENGINE = MergeTree
ORDER BY (checked_at, metric, batch_id);
