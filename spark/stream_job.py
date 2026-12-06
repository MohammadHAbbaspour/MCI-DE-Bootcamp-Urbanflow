"""UrbanFlow Kafka -> Spark -> HDFS/ClickHouse Structured Streaming job."""

from pyspark.sql import functions as F

from spark.aggregations import aggregate_traffic_1min
from spark.config import (
    AGGREGATION_WINDOW,
    EVENT_WATERMARK,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    STARTING_OFFSETS,
    STREET_DIMENSION_PATH,
    create_spark_session,
)
from spark.schemas import RAW_TRAFFIC_EVENT_SCHEMA, STREET_DIMENSION_SCHEMA
from spark.sinks import (
    write_bronze_stream,
    write_pipeline_rejects_to_clickhouse,
    write_rejected_stream,
    write_traffic_aggregates_to_clickhouse,
    write_traffic_events_to_clickhouse,
)
from spark.transformations import transform_valid_events
from spark.validation import validate_and_enrich


def read_kafka_stream(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
    )


def parse_traffic_events(kafka_df):
    """Parse JSON while retaining the exact source payload and Kafka metadata."""
    parsed = kafka_df.withColumn(
        "parsed",
        F.from_json(
            F.col("raw_payload"),
            RAW_TRAFFIC_EVENT_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            },
        ),
    )
    event_columns = [
        F.col(f"parsed.{field.name}").alias(field.name)
        for field in RAW_TRAFFIC_EVENT_SCHEMA.fields
    ]
    extracted = parsed.select(
        "raw_payload", "kafka_topic", "kafka_partition", "kafka_offset",
        "kafka_timestamp", "parsed", *event_columns,
    )
    return (
        extracted
        .withColumn(
            "json_parse_error",
            F.col("parsed").isNull() | F.col("_corrupt_record").isNotNull(),
        )
        .withColumn(
            "event_date",
            F.to_date(
                F.coalesce(
                    F.expr("try_to_timestamp(event_time)"), F.col("kafka_timestamp")
                )
            ),
        )
        .withColumn(
            "event_hour",
            F.date_format(
                F.coalesce(
                    F.expr("try_to_timestamp(event_time)"), F.col("kafka_timestamp")
                ),
                "HH",
            ),
        )
        .drop("parsed")
    )


def load_street_dimension(spark):
    """Load CSV using the exact positional schema of dim_streets.csv."""
    return (
        spark.read.option("header", "true")
        .option("mode", "FAILFAST")
        .schema(STREET_DIMENSION_SCHEMA)
        .csv(STREET_DIMENSION_PATH)
    )


def prepare_rejected_events(rejected_df):
    """Add a partition date, falling back to Kafka time for invalid event_time."""
    return rejected_df.withColumn(
        "event_date",
        F.coalesce(
            F.to_date(F.expr("try_to_timestamp(event_time)")),
            F.to_date("kafka_timestamp"),
        ),
    )


def run_pipeline(spark):
    kafka_df = read_kafka_stream(spark)
    parsed_df = parse_traffic_events(kafka_df)

    # Bronze keeps raw_payload and Kafka metadata even for invalid JSON/events.
    bronze_query = write_bronze_stream(parsed_df)

    streets_df = load_street_dimension(spark)
    valid_df, rejected_df = validate_and_enrich(parsed_df, streets_df)

    rejected_df = prepare_rejected_events(rejected_df)
    rejected_hdfs_query = write_rejected_stream(rejected_df)
    rejected_ch_query = write_pipeline_rejects_to_clickhouse(rejected_df)

    transformed_df = transform_valid_events(
        valid_df, watermark=EVENT_WATERMARK
    )
    events_query = write_traffic_events_to_clickhouse(transformed_df)

    aggregates_df = aggregate_traffic_1min(
        transformed_df, window_duration=AGGREGATION_WINDOW
    )
    aggregates_query = write_traffic_aggregates_to_clickhouse(aggregates_df)

    return [
        bronze_query,
        rejected_hdfs_query,
        rejected_ch_query,
        events_query,
        aggregates_query,
    ]


def main():
    spark = create_spark_session()
    try:
        run_pipeline(spark)
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
