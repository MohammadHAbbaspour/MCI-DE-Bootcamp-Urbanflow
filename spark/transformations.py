"""Streaming deduplication and event-level derived metrics."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def deduplicate_events(
    df: DataFrame,
    watermark: str = "2 minutes",
) -> DataFrame:
    """Deduplicate by the contract key (event_id, event timestamp)."""
    return (
        df.withWatermark("event_ts", watermark)
        .dropDuplicates(["event_id", "event_ts"])
    )


def add_derived_metrics(df: DataFrame) -> DataFrame:
    """Add event-level speed drop and congestion ratio."""
    return (
        df.withColumn(
            "speed_drop", F.col("free_flow_speed") - F.col("average_speed")
        )
        .withColumn(
            "congestion_ratio",
            F.col("vehicle_count") / F.when(
                F.col("road_capacity") > 0, F.col("road_capacity")
            ),
        )
    )


def add_partition_columns(df: DataFrame) -> DataFrame:
    """Add event date/hour for downstream partitioning and ingest time."""
    return (
        df.withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.date_format("event_ts", "HH"))
        .withColumn("event_time", F.col("event_ts"))
        .withColumn("ingest_time", F.current_timestamp())
    )


def transform_valid_events(
    df: DataFrame,
    watermark: str = "2 minutes",
) -> DataFrame:
    deduplicated_df = deduplicate_events(df, watermark=watermark)
    enriched_df = add_derived_metrics(deduplicated_df)
    return add_partition_columns(enriched_df)
