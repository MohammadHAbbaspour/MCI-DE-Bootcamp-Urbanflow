#!/bin/sh
set -eu

echo "[INIT] Loading dim_streets from CSV..."

clickhouse-client \
    --user "${CLICKHOUSE_USER}" \
    --password "${CLICKHOUSE_PASSWORD}" \
    --database "${CLICKHOUSE_DB}" \
    --query "
        INSERT INTO urbanflow.dim_streets
        (
            street_id,
            region_id,
            region_name,
            street_name,
            free_flow_speed,
            road_capacity
        )
        FORMAT CSVWithNames
    " < /docker-entrypoint-initdb.d/dim_streets.csv

echo "[INIT] dim_streets loaded successfully."
