CREATE DATABASE IF NOT EXISTS urbanflow;

USE urbanflow;


-- 1. Street reference data
-- Supports multi-city expansion and versioned dimension updates.
-- The composite key uniquely identifies a street within a city and region.

CREATE TABLE IF NOT EXISTS dim_streets
(
    street_id        UInt32,
    district_id        UInt16,
    district_name      String,
    street_name      String,
    free_flow_speed  Float32,
    road_capacity    UInt32
  -- version          UInt64,
 --   city             LowCardinality(String)
)
--ENGINE = ReplacingMergeTree(version)
ENGINE = ReplacingMergeTree
-- ORDER BY (city, street_id, district_id);
ORDER BY ( street_id, district_id);

-- 2. Validated and enriched traffic events
-- Spark handles event-level deduplication using event_id.
-- Monthly partitions and time-first sorting optimize time-based queries.
-- TTL automatically removes events older than 30 days.

CREATE TABLE IF NOT EXISTS traffic_events
(
    event_id          String,
    event_time        DateTime64(3, 'UTC'),

    city              LowCardinality(String),

    region_id         UInt16,
    region_name       LowCardinality(String),

    street_id         UInt32,
    street_name       String,

    vehicle_count     UInt16,
    average_speed     Float32,
    traffic_density   Float32,
    occupancy         Float32,

    weather           LowCardinality(String),
    temperature       Float32,
    precipitation     Float32

   -- free_flow_speed   Float32,
   -- road_capacity     UInt32,

   -- speed_drop        Float32,
    --congestion_ratio  Float32
)
ENGINE = ReplacingMergeTree(event_time)
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, city, region_id, street_id, event_id)
TTL toDateTime(event_time) + INTERVAL 30 DAY DELETE;


-- 3. One-minute traffic aggregates
-- Each row represents a city-region-street time window.
-- Stable batch versions support retry-safe replacement.
-- Time-first sorting optimizes Grafana time-range queries.

CREATE TABLE IF NOT EXISTS traffic_aggregates_1min
(
    window_start       DateTime('UTC'),
    window_end         DateTime('UTC'),

    city               LowCardinality(String),
    street_id          UInt32,
    street_name        String,
    region_id          UInt16,

    vehicle_count_sum  UInt32,
    avg_vehicle_count  Float32,
    avg_speed          Float32,
    avg_density        Float32,
    max_density        Float32,

    event_count        UInt32,

    free_flow_speed    Float32,
    road_capacity      UInt32,

    speed_drop         Float32,
    traffic_intensity  Float32,

    version            UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, city, region_id, street_id)
TTL window_start + INTERVAL 90 DAY DELETE;


-- 4. Pipeline rejection metrics
-- Stores aggregated data-quality metrics for monitoring.
-- Detailed rejected payloads are retained separately in HDFS.

CREATE TABLE IF NOT EXISTS pipeline_rejects
(
    ts      DateTime64(3, 'UTC'),
    reason  LowCardinality(String),
    cnt     UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (ts, reason)
TTL toDateTime(ts) + INTERVAL 30 DAY DELETE;
