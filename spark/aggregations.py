
"""One-minute traffic aggregation at street-region grain."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_traffic_1min(
    df: DataFrame,
    window_duration: str = "1 minute",
) -> DataFrame:
    """Aggregate by (window, street_id, region_id), as required by contract."""
    aggregated_df = (
        df.groupBy(
            F.window(F.col("event_ts"), window_duration).alias("time_window"),
            F.col("street_id"),
            F.col("region_id"),
        )
        .agg(
            F.sum("vehicle_count").alias("vehicle_count_sum"),
            F.avg("vehicle_count").alias("avg_vehicle_count"),
            F.avg("average_speed").alias("avg_speed"),
            F.avg("traffic_density").alias("avg_density"),
            F.max("traffic_density").alias("max_density"),
            F.count(F.lit(1)).alias("event_count"),
            F.first("street_name", ignorenulls=True).alias("street_name"),
            F.first("region_name", ignorenulls=True).alias("region_name"),
            F.first("free_flow_speed", ignorenulls=True).alias("free_flow_speed"),
            F.first("road_capacity", ignorenulls=True).alias("road_capacity"),
        )
    )

    return (
        aggregated_df
        .withColumn("window_start", F.col("time_window.start"))
        .withColumn("window_end", F.col("time_window.end"))
        .withColumn("speed_drop", F.col("free_flow_speed") - F.col("avg_speed"))
        .withColumn(
            "traffic_intensity",
            F.col("avg_vehicle_count") / F.when(
                F.col("road_capacity") > 0, F.col("road_capacity")
            ),
        )
        .withColumn("event_date", F.to_date("window_start"))
        .withColumn("updated_at", F.current_timestamp())
        .drop("time_window")
    )
