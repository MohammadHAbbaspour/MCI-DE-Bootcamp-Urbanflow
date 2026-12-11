CREATE DATABASE IF NOT EXISTS urbanflow;


-- Street reference data used by Spark for validation and enrichment.
-- One row per street and district.
CREATE TABLE IF NOT EXISTS urbanflow.dim_streets
(
    street_id       UInt32,
    region_id       UInt8,                 -- District IDs range from 1 to 22.
    region_name     LowCardinality(String),
    street_name     LowCardinality(String),
    free_flow_speed Float32,                -- Reference speed in km/h.
    road_capacity   UInt32                  -- Estimated vehicle capacity per 60 seconds.
)
ENGINE = ReplacingMergeTree
ORDER BY (region_id, street_id);             -- A street can span multiple districts.


-- Validated, deduplicated, and enriched traffic events from Spark.
-- Used for recent-event inspection and event-level analysis.
CREATE TABLE IF NOT EXISTS urbanflow.traffic_events
(
    event_id         String,
    event_time       DateTime64(3, 'UTC') CODEC(DoubleDelta, LZ4),
    ingest_time      DateTime64(3, 'UTC') CODEC(DoubleDelta, LZ4),

    city             LowCardinality(String),
    region_id        UInt8,
    region_name      LowCardinality(String),
    street_id        UInt32,
    street_name      LowCardinality(String),

    vehicle_count    UInt16,                -- Validated range is 0–2000.
    average_speed    Float32,
    traffic_density  Float32,
    occupancy        Float32,

    weather          LowCardinality(String),
    temperature      Float32,
    precipitation    Float32,

    free_flow_speed  Float32,
    road_capacity    UInt32,
    speed_drop       Float32,               -- Free-flow speed minus observed speed.
    congestion_ratio Float32,               -- Vehicle count divided by road capacity.

    -- ClickHouse derives these columns from the UTC event timestamp.
    event_date       Date  MATERIALIZED toDate(event_time),
    event_hour       UInt8 MATERIALIZED toHour(event_time)
)
ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(event_date)
-- Supports district and street filters. Event ID distinguishes events at the same time.
ORDER BY (region_id, street_id, event_time, event_id)
TTL event_date + INTERVAL 30 DAY;


-- Finalized one-minute Spark aggregates by district and street.
-- Supports monitoring dashboards and hourly or daily rollups at query time.
CREATE TABLE IF NOT EXISTS urbanflow.traffic_aggregates_1min
(
    street_id         UInt32,
    region_id         UInt8,

    vehicle_count_sum UInt32,
    avg_vehicle_count Float32,
    avg_speed         Float32,
    avg_density       Float32,
    max_density       Float32,
    event_count       UInt32,               -- Weight for rollups across minute windows.

    street_name       LowCardinality(String),
    region_name       LowCardinality(String),
    free_flow_speed   Float32,
    road_capacity     UInt32,

    window_start      DateTime64(3, 'UTC') CODEC(DoubleDelta, LZ4),
    window_end        DateTime64(3, 'UTC') CODEC(DoubleDelta, LZ4),
    speed_drop        Float32,
    traffic_intensity Float32,

    updated_at        DateTime64(3, 'UTC') CODEC(DoubleDelta, LZ4),
    event_date        Date MATERIALIZED toDate(window_start)
)
ENGINE = ReplacingMergeTree(updated_at)     -- Retains the latest version of each window on merge.
PARTITION BY toYYYYMM(event_date)
ORDER BY (region_id, street_id, window_start)
TTL event_date + INTERVAL 90 DAY;


-- Rejection counts by validation reason and Spark micro-batch.
-- A record can contribute to multiple reasons.
CREATE TABLE IF NOT EXISTS urbanflow.pipeline_reject_stats
(
    ts       DateTime64(3, 'UTC'),           -- Reuse the original batch timestamp on retry.
    query_id UUID,                          -- Stable ID of the streaming query.
    batch_id UInt64,
    reason   LowCardinality(String),
    cnt      UInt32
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (query_id, batch_id, reason)       -- Identifies a reason within a batch.
TTL toDateTime(ts, 'UTC') + INTERVAL 30 DAY;
