"""Contract validation and street-dimension enrichment."""

from functools import reduce
from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


EVENT_ID_PATTERN = r"^evt_[0-9a-fA-F]{16}$"
VALID_WEATHER = ("Sunny", "Cloudy", "Rainy", "Snowy")
MIN_REGION_ID = 1
MAX_REGION_ID = 22


def _safe_cast(column_name: str, data_type: str):
    """Cast a raw string without aborting the whole micro-batch."""
    return F.expr(f"try_cast(`{column_name}` AS {data_type})")


def _reason(condition, code: str):
    """Produce a zero- or one-element array of rejection codes."""
    return F.when(
        F.coalesce(condition, F.lit(False)), F.array(F.lit(code))
    ).otherwise(F.array().cast("array<string>"))


def validate_and_enrich(
    raw_df: DataFrame,
    streets_df: DataFrame,
) -> Tuple[DataFrame, DataFrame]:
    """Return (valid_events, rejected_events), preserving raw payload fields.

    Street lookup always uses the composite key (street_id, region_id).
    Rejected rows retain raw_payload, Kafka metadata and all rejection codes.
    """

    staged = (
        raw_df
        .withColumn("_region_id", _safe_cast("region_id", "INT"))
        .withColumn("_street_id", _safe_cast("street_id", "INT"))
        .withColumn("_vehicle_count", _safe_cast("vehicle_count", "INT"))
        .withColumn("_average_speed", _safe_cast("average_speed", "DOUBLE"))
        .withColumn("_traffic_density", _safe_cast("traffic_density", "DOUBLE"))
        .withColumn("_occupancy", _safe_cast("occupancy", "DOUBLE"))
        .withColumn("_temperature", _safe_cast("temperature", "DOUBLE"))
        .withColumn("_precipitation", _safe_cast("precipitation", "DOUBLE"))
        .withColumn("_event_ts", F.expr("try_to_timestamp(event_time)"))
    )

    dimension = streets_df.select(
        F.col("street_id").alias("_dim_street_id"),
        F.col("region_id").alias("_dim_region_id"),
        F.col("street_name").alias("_dim_street_name"),
        F.col("region_name").alias("_dim_region_name"),
        F.col("free_flow_speed").alias("_free_flow_speed"),
        F.col("road_capacity").alias("_road_capacity"),
    )

    joined = (
        staged.alias("e")
        .join(
            dimension.alias("d"),
            (F.col("e._street_id") == F.col("d._dim_street_id"))
            & (F.col("e._region_id") == F.col("d._dim_region_id")),
            "left",
        )
        .select(
            "e.*",
            # Keep both dimension key columns available for existence checks.
            F.col("d._dim_street_id"),
            F.col("d._dim_region_id"),
            F.col("d._dim_street_name"),
            F.col("d._dim_region_name"),
            F.col("d._free_flow_speed"),
            F.col("d._road_capacity"),
        )
    )

    reasons = [
        _reason(
            F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
            "null_event_id",
        ),
        _reason(
            F.col("event_id").isNotNull()
            & (F.trim(F.col("event_id")) != "")
            & (~F.col("event_id").rlike(EVENT_ID_PATTERN)),
            "bad_event_id_format",
        ),
        _reason(F.col("_event_ts").isNull(), "bad_event_time"),
        _reason(
            F.col("json_parse_error") == F.lit(True), "malformed_json"
        ) if "json_parse_error" in joined.columns else _reason(
            F.lit(False), "malformed_json"
        ),
        _reason(
            F.col("city").isNull() | (F.trim(F.col("city")) == ""),
            "missing_city",
        ),
        _reason(
            F.col("city").isNotNull()
            & (F.trim(F.col("city")) != "")
            & (F.trim(F.col("city")) != "Tehran"),
            "invalid_city",
        ),
        _reason(F.col("_region_id").isNull(), "missing_region_id"),
        _reason(
            F.col("_region_id").isNotNull()
            & (~F.col("_region_id").between(MIN_REGION_ID, MAX_REGION_ID)),
            "bad_region_id",
        ),
        _reason(
            F.col("region_name").isNull()
            | (F.trim(F.col("region_name")) == ""),
            "missing_region_name",
        ),
        _reason(
            F.col("_dim_region_id").isNotNull()
            & (F.trim(F.col("region_name")) != F.col("_dim_region_name")),
            "region_name_mismatch",
        ),
        _reason(
            F.col("_street_id").isNull() | (F.col("_street_id") <= 0),
            "bad_street_id",
        ),
        _reason(
            F.col("street_name").isNull()
            | (F.trim(F.col("street_name")) == ""),
            "missing_street_name",
        ),
        _reason(
            F.col("_street_id").isNotNull()
            & F.col("_region_id").isNotNull()
            & F.col("_dim_street_id").isNull(),
            "unknown_street",
        ),
        _reason(
            F.col("_dim_street_id").isNotNull()
            & (F.trim(F.col("street_name")) != F.col("_dim_street_name")),
            "street_name_mismatch",
        ),
        _reason(
            F.col("_vehicle_count").isNull()
            | (~F.col("_vehicle_count").between(0, 2000)),
            "bad_vehicle_count",
        ),
        _reason(
            F.col("_average_speed").isNull()
            | (~F.col("_average_speed").between(0, 200)),
            "bad_average_speed",
        ),
        _reason(
            F.col("_traffic_density").isNull()
            | (~F.col("_traffic_density").between(0, 1)),
            "bad_traffic_density",
        ),
        _reason(
            F.col("_occupancy").isNull()
            | (~F.col("_occupancy").between(0, 1)),
            "bad_occupancy",
        ),
        _reason(
            F.col("weather").isNull()
            | (~F.col("weather").isin(*VALID_WEATHER)),
            "bad_weather",
        ),
        _reason(
            F.col("_temperature").isNull()
            | (~F.col("_temperature").between(-50, 60)),
            "bad_temperature",
        ),
        _reason(
            F.col("_precipitation").isNull()
            | (~F.col("_precipitation").between(0, 200)),
            "bad_precipitation",
        ),
        _reason(
            F.col("_road_capacity").isNull() | (F.col("_road_capacity") <= 0),
            "invalid_road_capacity",
        ),
        _reason(
            F.col("_free_flow_speed").isNull()
            | (F.col("_free_flow_speed") < 0),
            "invalid_free_flow_speed",
        ),
    ]

    joined = joined.withColumn(
        "_reject_reasons",
        reduce(lambda left, right: F.concat(left, right), reasons),
    )

    valid_df = (
        joined.filter(F.size("_reject_reasons") == 0)
        .withColumn("region_id", F.col("_region_id"))
        .withColumn("street_id", F.col("_street_id"))
        .withColumn("vehicle_count", F.col("_vehicle_count"))
        .withColumn("average_speed", F.col("_average_speed"))
        .withColumn("traffic_density", F.col("_traffic_density"))
        .withColumn("occupancy", F.col("_occupancy"))
        .withColumn("temperature", F.col("_temperature"))
        .withColumn("precipitation", F.col("_precipitation"))
        .withColumn("event_ts", F.col("_event_ts"))
        .withColumn("free_flow_speed", F.col("_free_flow_speed"))
        .withColumn("road_capacity", F.col("_road_capacity"))
        .drop(
            "_region_id", "_street_id", "_vehicle_count", "_average_speed",
            "_traffic_density", "_occupancy", "_temperature", "_precipitation",
            "_event_ts", "_dim_street_id", "_dim_region_id",
            "_dim_street_name", "_dim_region_name", "_free_flow_speed",
            "_road_capacity", "_reject_reasons",
        )
    )

    rejected_df = (
        joined.filter(F.size("_reject_reasons") > 0)
        .withColumnRenamed("_reject_reasons", "rejection_reasons")
        .drop(
            "_region_id", "_street_id", "_vehicle_count", "_average_speed",
            "_traffic_density", "_occupancy", "_temperature", "_precipitation",
            "_event_ts", "_dim_street_id", "_dim_region_id",
            "_dim_street_name", "_dim_region_name", "_free_flow_speed",
            "_road_capacity",
        )
    )

    return valid_df, rejected_df
