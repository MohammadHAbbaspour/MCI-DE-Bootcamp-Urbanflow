"""Spark schemas for the UrbanFlow traffic pipeline."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


# Read event values as strings first. This lets validation retain malformed
# values (for example, "not-a-number") instead of failing during JSON parsing.
RAW_TRAFFIC_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_time", StringType(), True),
        StructField("city", StringType(), True),
        StructField("region_id", StringType(), True),
        StructField("region_name", StringType(), True),
        StructField("street_id", StringType(), True),
        StructField("street_name", StringType(), True),
        StructField("vehicle_count", StringType(), True),
        StructField("average_speed", StringType(), True),
        StructField("traffic_density", StringType(), True),
        StructField("occupancy", StringType(), True),
        StructField("weather", StringType(), True),
        StructField("temperature", StringType(), True),
        StructField("precipitation", StringType(), True),
        # Spark uses this field in PERMISSIVE mode to retain malformed JSON.
        StructField("_corrupt_record", StringType(), True),
    ]
)


# Column order intentionally matches data/dim_streets.csv:
# street_id,region_id,region_name,street_name,free_flow_speed,road_capacity
# Composite business key: (street_id, region_id), not street_id alone.
STREET_DIMENSION_SCHEMA = StructType(
    [
        StructField("street_id", IntegerType(), False),
        StructField("region_id", IntegerType(), False),
        StructField("region_name", StringType(), False),
        StructField("street_name", StringType(), False),
        StructField("free_flow_speed", DoubleType(), False),
        StructField("road_capacity", IntegerType(), False),
    ]
)
