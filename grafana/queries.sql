-- =============================================================================
-- URBANFLOW | GRAFANA QUERY PACK
-- ClickHouse datasource | SQL query mode
--
-- Dashboards:
--   A. Traffic Monitoring (REQUIRED)
--   B. Traffic Analytics (OPTIONAL)
--   C. Pipeline Monitoring (RECOMMENDED)
--
-- DATA-CONTRACT ASSUMPTIONS TO VERIFY AGAINST THE FINAL ClickHouse DDL
-- traffic_aggregates_1min:
--   window_start, street_id, street_name, region_id,
--   vehicle_count_sum, avg_speed, avg_density, max_density, event_count,
--   speed_drop, traffic_intensity
--
-- traffic_events:
--   event_id, event_time, ingest_time, street_id, street_name, region_id,
--   vehicle_count, average_speed, traffic_density, weather
--
-- pipeline_rejects (assumed by the original queries.sql):
--   ts, reason, cnt
--
-- In particular, verify street_name, speed_drop, traffic_intensity and the
-- exact pipeline_rejects structure before treating this file as executable.
--
-- CALCULATION RULES
-- 1) City/region averages are weighted by event_count:
--      sum(metric * event_count) / sum(event_count)
-- 2) vehicle_count_sum and event_count are additive across buckets.
-- 3) Peak density uses max(max_density), not avg(max_density).
-- 4) FINAL is retained for traffic_aggregates_1min because the original file
--    describes it as ReplacingMergeTree. Benchmark its cost after checking
--    the actual engine and ORDER BY key.
-- 5) traffic_events is queried without FINAL because Spark is expected to
--    deduplicate event_id upstream. Change only if the real write model requires it.
--
-- Grafana macros:
--   $__timeFilter(column)
--   $__timeInterval(column)
-- =============================================================================


-- =============================================================================
-- DASHBOARD A | TRAFFIC MONITORING (REQUIRED)
-- =============================================================================

-- [M01] CITY KPI SUMMARY
-- Visualization: Stat
-- Total vehicles, weighted average speed/density, peak density, event count.
SELECT
    sum(vehicle_count_sum) AS total_vehicles,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density,
    round(max(max_density), 3) AS peak_density,
    sum(event_count) AS total_events
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start);


-- [M02] VEHICLE VOLUME OVER TIME
-- Visualization: Time series (line or bars)
SELECT
    $__timeInterval(window_start) AS time,
    sum(vehicle_count_sum) AS vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY time
ORDER BY time;


-- [M03] WEIGHTED AVERAGE SPEED OVER TIME
-- Visualization: Time series
SELECT
    $__timeInterval(window_start) AS time,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY time
ORDER BY time;


-- [M04] WEIGHTED TRAFFIC DENSITY OVER TIME
-- Visualization: Time series
SELECT
    $__timeInterval(window_start) AS time,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY time
ORDER BY time;


-- [M05] REGION COMPARISON
-- Visualization: Bar chart or table
SELECT
    region_id,
    sum(vehicle_count_sum) AS total_vehicles,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density,
    round(max(max_density), 3) AS peak_density,
    sum(event_count) AS total_events
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY region_id
ORDER BY total_vehicles DESC;


-- [M06] TOP 10 MOST CONGESTED STREET-REGION PAIRS
-- Visualization: Table
-- DDL dependency: street_name and speed_drop must exist in the aggregate table.
SELECT
    street_id,
    street_name,
    region_id,
    sum(vehicle_count_sum) AS total_vehicles,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density,
    round(max(max_density), 3) AS peak_density,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    round(sum(speed_drop * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_drop_kmh
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY street_id, street_name, region_id
ORDER BY avg_density DESC, peak_density DESC
LIMIT 10;


-- [M07] RECENT STREET CONDITIONS (LAST 5 MINUTES)
-- Visualization: Table
-- Rolling live view; intentionally independent of the dashboard time picker.
SELECT
    street_id,
    street_name,
    region_id,
    count() AS events_last_5m,
    sum(vehicle_count) AS vehicles_last_5m,
    round(avg(average_speed), 1) AS avg_speed_kmh,
    round(avg(traffic_density), 3) AS avg_density,
    max(event_time) AS last_event_time
FROM urbanflow.traffic_events
WHERE event_time >= now() - INTERVAL 5 MINUTE
GROUP BY street_id, street_name, region_id
ORDER BY avg_density DESC
LIMIT 20;


-- [M08] AVERAGE SPEED DROP BY REGION
-- Visualization: Bar chart
-- Requires speed_drop to be calculated upstream by Spark after joining dim_streets.
SELECT
    region_id,
    round(sum(speed_drop * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_drop_kmh
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY region_id
ORDER BY avg_speed_drop_kmh DESC;


-- [M09] TRAFFIC INTENSITY BY REGION
-- Visualization: Bar chart or Gauge
-- Requires traffic_intensity to be produced by Spark. Confirm its business formula.
SELECT
    region_id,
    round(sum(traffic_intensity * event_count) / nullIf(sum(event_count), 0), 3) AS avg_traffic_intensity
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY region_id
ORDER BY avg_traffic_intensity DESC;


-- [M10] PEAK DENSITY BY STREET-REGION
-- Visualization: Table or horizontal bar chart
SELECT
    street_id,
    street_name,
    region_id,
    round(max(max_density), 3) AS peak_density,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    sum(vehicle_count_sum) AS total_vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY street_id, street_name, region_id
ORDER BY peak_density DESC
LIMIT 10;


-- =============================================================================
-- DASHBOARD B | TRAFFIC ANALYTICS (OPTIONAL)
-- =============================================================================

-- [A01] RUSH-HOUR PROFILE BY HOUR OF DAY (TEHRAN TIME)
-- Visualization: Bar chart
SELECT
    toHour(window_start, 'Asia/Tehran') AS hour_of_day,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    sum(vehicle_count_sum) AS total_vehicles,
    sum(event_count) AS total_events
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY hour_of_day
ORDER BY hour_of_day;


-- [A02] WEEKDAY x HOUR DENSITY MATRIX
-- Visualization: Heatmap-like matrix/table; Grafana may need a pivot transformation.
-- weekday_num: 1=Monday ... 7=Sunday.
SELECT
    toDayOfWeek(window_start, 'Asia/Tehran') AS weekday_num,
    toHour(window_start, 'Asia/Tehran') AS hour_of_day,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density,
    sum(vehicle_count_sum) AS total_vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY weekday_num, hour_of_day
ORDER BY weekday_num, hour_of_day;


-- [A03] WEATHER IMPACT ON TRAFFIC
-- Visualization: Bar chart or table
SELECT
    weather,
    count() AS event_count,
    sum(vehicle_count) AS total_vehicles,
    round(avg(average_speed), 1) AS avg_speed_kmh,
    round(avg(traffic_density), 3) AS avg_density
FROM urbanflow.traffic_events
WHERE $__timeFilter(event_time)
  AND weather IS NOT NULL
  AND weather != ''
GROUP BY weather
ORDER BY event_count DESC;


-- [A04] TRAFFIC PROFILE BY DAY OF WEEK
-- Visualization: Bar chart
SELECT
    toDayOfWeek(window_start, 'Asia/Tehran') AS weekday_num,
    sum(vehicle_count_sum) AS total_vehicles,
    round(sum(avg_speed * event_count) / nullIf(sum(event_count), 0), 1) AS avg_speed_kmh,
    round(sum(avg_density * event_count) / nullIf(sum(event_count), 0), 3) AS avg_density
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY weekday_num
ORDER BY weekday_num;


-- [A05] STREETS WITH THE MOST VARIABLE SPEED
-- Visualization: Table; requires multiple time windows to be meaningful.
SELECT
    street_id,
    street_name,
    region_id,
    round(stddevPop(avg_speed), 2) AS speed_stddev_kmh,
    round(avg(avg_density), 3) AS mean_window_density,
    sum(event_count) AS total_events
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY street_id, street_name, region_id
HAVING sum(event_count) >= 5
ORDER BY speed_stddev_kmh DESC
LIMIT 10;


-- =============================================================================
-- DASHBOARD C | PIPELINE MONITORING (RECOMMENDED)
-- =============================================================================

-- [P01] PROCESSING / INGESTION LATENCY OVER TIME
-- Visualization: Time series (average and P95)
-- Latency = ingest_time - event_time. Negative values are excluded.
SELECT
    time,
    round(avg(latency_ms) / 1000, 3) AS avg_latency_seconds,
    round(quantileTDigest(0.95)(latency_ms) / 1000, 3) AS p95_latency_seconds
FROM
(
    SELECT
        $__timeInterval(ingest_time) AS time,
        dateDiff('millisecond', event_time, ingest_time) AS latency_ms
    FROM urbanflow.traffic_events
    WHERE $__timeFilter(ingest_time)
      AND ingest_time >= event_time
)
GROUP BY time
ORDER BY time;


-- [P02] VALID EVENTS PER TIME BUCKET
-- Visualization: Time series
SELECT
    $__timeInterval(ingest_time) AS time,
    count() AS valid_events
FROM urbanflow.traffic_events
WHERE $__timeFilter(ingest_time)
GROUP BY time
ORDER BY time;


-- [P03] REJECTED EVENTS PER TIME BUCKET AND REASON
-- Visualization: Time series / stacked bars
-- Assumes pipeline_rejects(ts, reason, cnt).
SELECT
    $__timeInterval(ts) AS time,
    reason,
    sum(cnt) AS rejected_events
FROM urbanflow.pipeline_rejects
WHERE $__timeFilter(ts)
GROUP BY time, reason
ORDER BY time, reason;


-- [P04] REJECTION REASONS SUMMARY
-- Visualization: Bar chart
SELECT
    reason,
    sum(cnt) AS rejected_events
FROM urbanflow.pipeline_rejects
WHERE $__timeFilter(ts)
GROUP BY reason
ORDER BY rejected_events DESC;


-- [P05] REJECT RATE KPI
-- Visualization: Stat or Gauge
-- Assumes rejected and valid counts use comparable timestamps and time windows.
WITH
    ifNull((
        SELECT sum(cnt)
        FROM urbanflow.pipeline_rejects
        WHERE $__timeFilter(ts)
    ), 0) AS rejected_count,
    (
        SELECT count()
        FROM urbanflow.traffic_events
        WHERE $__timeFilter(ingest_time)
    ) AS valid_count
SELECT
    valid_count,
    rejected_count,
    valid_count + rejected_count AS total_processed,
    round(100.0 * rejected_count / nullIf(valid_count + rejected_count, 0), 2) AS reject_rate_pct;


-- [P06] LATEST INGESTION FRESHNESS
-- Visualization: Stat
SELECT
    max(ingest_time) AS last_ingest_time,
    dateDiff('second', max(ingest_time), now()) AS seconds_since_last_ingest
FROM urbanflow.traffic_events;


-- [P07] VALID VS REJECTED EVENTS OVER TIME
-- Visualization: Time series with metric/series field.
-- Depending on plugin version, set query format to Time series and map metric/value.
SELECT
    time,
    'valid' AS metric,
    valid_events AS value
FROM
(
    SELECT
        $__timeInterval(ingest_time) AS time,
        count() AS valid_events
    FROM urbanflow.traffic_events
    WHERE $__timeFilter(ingest_time)
    GROUP BY time
)
UNION ALL
SELECT
    time,
    'rejected' AS metric,
    rejected_events AS value
FROM
(
    SELECT
        $__timeInterval(ts) AS time,
        sum(cnt) AS rejected_events
    FROM urbanflow.pipeline_rejects
    WHERE $__timeFilter(ts)
    GROUP BY time
)
ORDER BY time, metric;


-- =============================================================================
-- BEFORE USING:
-- 1) Compare referenced columns with the final CREATE TABLE statements.
-- 2) Verify the engine and ORDER BY key of traffic_aggregates_1min.
-- 3) Verify pipeline_rejects(ts, reason, cnt); otherwise adapt P03-P05/P07.
-- 4) Verify speed_drop and traffic_intensity are produced by Spark.
-- 5) Test each query in ClickHouse/Grafana with a small time range first.
-- =============================================================================
