"""Parquet sinks for the UrbanFlow Structured Streaming job."""

from pyspark.sql import DataFrame

from spark.config import (
    CHECKPOINT_AGGREGATES_PATH,
    CHECKPOINT_EVENTS_PATH,
    CHECKPOINT_RAW_PATH,
    CHECKPOINT_REJECTED_PATH,
    HDFS_AGGREGATES_PATH,
    HDFS_BRONZE_PATH,
    HDFS_EVENTS_PATH,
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


def write_processed_events_stream(df: DataFrame):
    """Persist validated, deduplicated and enriched events for downstream loaders."""
    columns = [
        "event_id", "event_time", "ingest_time", "city", "region_id",
        "region_name", "street_id", "street_name", "vehicle_count",
        "average_speed", "traffic_density", "occupancy", "weather",
        "temperature", "precipitation", "free_flow_speed", "road_capacity",
        "speed_drop", "congestion_ratio", "event_date", "event_hour",
    ]
    return write_hdfs_stream(
        df.select(*columns),
        HDFS_EVENTS_PATH,
        CHECKPOINT_EVENTS_PATH,
        ("event_date", "event_hour"),
    )


def write_aggregates_stream(df: DataFrame):
    """Persist finalized one-minute aggregates for downstream loaders."""
    return write_hdfs_stream(
        df,
        HDFS_AGGREGATES_PATH,
        CHECKPOINT_AGGREGATES_PATH,
        ("event_date",),
    )
