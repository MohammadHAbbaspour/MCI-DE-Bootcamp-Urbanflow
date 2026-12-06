"""HDFS Parquet and ClickHouse HTTP sinks for Structured Streaming."""

import base64
import json
import re
from datetime import date, datetime
from decimal import Decimal
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.config import (
    CHECKPOINT_AGGREGATES_PATH,
    CHECKPOINT_EVENTS_PATH,
    CHECKPOINT_PIPELINE_REJECTS_PATH,
    CHECKPOINT_RAW_PATH,
    CHECKPOINT_REJECTED_PATH,
    CLICKHOUSE_BATCH_SIZE,
    CLICKHOUSE_DATABASE,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_URL,
    CLICKHOUSE_USER,
    HDFS_BRONZE_PATH,
    HDFS_REJECTED_PATH,
    STREAMING_TRIGGER_INTERVAL,
)


def write_hdfs_stream(
    df: DataFrame,
    output_path: str,
    checkpoint_path: str,
    partition_columns: tuple = (),
):
    writer = (
        df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=STREAMING_TRIGGER_INTERVAL)
    )
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
    return writer.start()


def write_bronze_stream(df: DataFrame):
    """Persist original JSON payload and Kafka metadata before validation."""
    bronze_columns = [
        "raw_payload", "kafka_topic", "kafka_partition", "kafka_offset",
        "kafka_timestamp", "event_date", "event_hour",
    ]
    return write_hdfs_stream(
        df.select(*bronze_columns),
        HDFS_BRONZE_PATH,
        CHECKPOINT_RAW_PATH,
        ("event_date", "event_hour"),
    )


def write_rejected_stream(df: DataFrame):
    return write_hdfs_stream(
        df,
        HDFS_REJECTED_PATH,
        CHECKPOINT_REJECTED_PATH,
        ("event_date",),
    )


def _json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Unsupported JSON value: {type(value).__name__}")


def _clickhouse_headers():
    credentials = base64.b64encode(
        f"{CLICKHOUSE_USER}:{CLICKHOUSE_PASSWORD}".encode("utf-8")
    ).decode("ascii")
    return {
        "Authorization": f"Basic {credentials}",
        "Content-Type": "application/x-ndjson",
    }


def _send_clickhouse_request(table_name, rows, deduplication_token):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table_name):
        raise ValueError("Invalid ClickHouse table name")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", CLICKHOUSE_DATABASE):
        raise ValueError("Invalid ClickHouse database name")

    query = (
        f"INSERT INTO {CLICKHOUSE_DATABASE}.{table_name} FORMAT JSONEachRow"
    )
    # The token makes a retried micro-batch/chunk deduplicable on supported
    # MergeTree-family tables. Actual deduplication depends on the table engine
    # and ClickHouse deduplication settings/retention window.
    params = {
        "query": query,
        "insert_deduplication_token": deduplication_token,
    }
    url = f"{CLICKHOUSE_URL}/?{urlencode(params)}"
    payload = "\n".join(
        json.dumps(row, default=_json_default, ensure_ascii=False)
        for row in rows
    ) + "\n"
    request = Request(
        url=url,
        data=payload.encode("utf-8"),
        headers=_clickhouse_headers(),
        method="POST",
    )
    with urlopen(request, timeout=60) as response:
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"ClickHouse HTTP status: {response.status}")


def _insert_clickhouse_rows(
    df: DataFrame,
    table_name: str,
    batch_id: int,
    stream_token: str,
):
    """Insert rows incrementally; never collect a full micro-batch in memory."""
    iterator = df.toJSON().toLocalIterator()
    chunk_number = 0
    rows = []
    for row_json in iterator:
        rows.append(json.loads(row_json))
        if len(rows) >= CLICKHOUSE_BATCH_SIZE:
            token = f"{stream_token}-{batch_id}-{chunk_number}"
            _send_clickhouse_request(table_name, rows, token)
            rows = []
            chunk_number += 1
    if rows:
        token = f"{stream_token}-{batch_id}-{chunk_number}"
        _send_clickhouse_request(table_name, rows, token)


def write_clickhouse_stream(
    df: DataFrame,
    table_name: str,
    checkpoint_path: str,
    stream_token: str,
):
    def write_batch(batch_df: DataFrame, batch_id: int):
        _insert_clickhouse_rows(
            batch_df, table_name, batch_id, stream_token
        )

    return (
        df.writeStream.outputMode("append")
        .foreachBatch(write_batch)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=STREAMING_TRIGGER_INTERVAL)
        .start()
    )


def write_traffic_events_to_clickhouse(df: DataFrame):
    """Write the event columns consumed by the UrbanFlow event table/Grafana."""
    columns = [
        "event_id", "event_time", "ingest_time", "city", "region_id",
        "region_name", "street_id", "street_name", "vehicle_count",
        "average_speed", "traffic_density", "occupancy", "weather",
        "temperature", "precipitation", "free_flow_speed", "road_capacity",
        "speed_drop", "congestion_ratio",
    ]
    return write_clickhouse_stream(
        df.select(*columns),
        "traffic_events",
        CHECKPOINT_EVENTS_PATH,
        "traffic-events",
    )


def write_traffic_aggregates_to_clickhouse(df: DataFrame):
    columns = [
        "window_start", "window_end", "street_id", "street_name",
        "region_id", "region_name", "vehicle_count_sum", "avg_vehicle_count",
        "avg_speed", "avg_density", "max_density", "event_count",
        "speed_drop", "traffic_intensity", "free_flow_speed", "road_capacity",
    ]
    return write_clickhouse_stream(
        df.select(*columns),
        "traffic_aggregates_1min",
        CHECKPOINT_AGGREGATES_PATH,
        "traffic-aggregates-1min",
    )


def write_pipeline_rejects_to_clickhouse(df: DataFrame):
    """Write one (ts, reason, cnt=1) row per rejection reason for Grafana."""
    rejects = (
        df.withColumn(
            "ts",
            F.coalesce(
                F.expr("try_to_timestamp(event_time)"),
                F.col("kafka_timestamp"),
                F.current_timestamp(),
            ),
        )
        .withColumn("reason", F.explode("rejection_reasons"))
        .withColumn("cnt", F.lit(1).cast("long"))
        .select("ts", "reason", "cnt")
    )
    return write_clickhouse_stream(
        rejects,
        "pipeline_rejects",
        CHECKPOINT_PIPELINE_REJECTS_PATH,
        "pipeline-rejects",
    )
