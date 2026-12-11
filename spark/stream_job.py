"""Archive Kafka messages in HDFS and publish analytics to ClickHouse."""

import logging
from threading import Event

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.aggregations import aggregate_traffic_1min
from spark.config import (
    AGGREGATION_WINDOW,
    CHECKPOINT_BASE_PATH,
    EVENT_WATERMARK,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    STARTING_OFFSETS,
    STREAMING_TRIGGER_INTERVAL,
    STREET_DIMENSION_PATH,
    create_spark_session,
)
from spark.schemas import RAW_TRAFFIC_EVENT_SCHEMA, STREET_DIMENSION_SCHEMA
from spark.sinks import write_bronze_stream, write_rejected_stream
from spark.transformations import transform_valid_events
from spark.validation import validate_and_enrich
from storage.clickhouse_sink import ClickHouseSink
from storage.config import CLICKHOUSE_TRIGGER_INTERVAL


def read_kafka_stream(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "true")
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


def build_reject_stats(frame, query_id, batch_id):
    """Count each rejected message once and each distinct reason separately."""
    counts = (
        frame.select(
            "kafka_timestamp",
            F.explode(
                F.array_union("rejection_reasons", F.array(F.lit("__records__")))
            ).alias("reason"),
        )
        .groupBy("reason")
        .agg(
            F.count(F.lit(1)).alias("cnt"),
            F.max("kafka_timestamp").alias("reason_ts"),
        )
    )
    return (
        counts
        .withColumn("ts", F.max("reason_ts").over(Window.partitionBy()))
        .withColumn("query_id", F.lit(query_id))
        .withColumn("batch_id", F.lit(batch_id))
    )


def write_clickhouse_stream(frame, sink, table, prepare_batch=None):
    """Give each direct stream a checkpoint distinct from the HDFS loader."""
    query_ready = Event()
    query_id = None

    def write_batch(batch, batch_id):
        if not query_ready.wait(timeout=30):
            raise RuntimeError(f"Spark query ID was not initialized for {table}.")
        if prepare_batch is not None:
            batch = prepare_batch(batch, query_id, batch_id)
        sink.insert_frame(table, batch, query_id, batch_id)

    name = f"clickhouse_direct_{table}"
    query = (
        frame.writeStream.queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE_PATH}/{name}")
        .trigger(processingTime=CLICKHOUSE_TRIGGER_INTERVAL or STREAMING_TRIGGER_INTERVAL)
        .foreachBatch(write_batch)
        .start()
    )
    query_id = str(query.id)
    query_ready.set()
    return query


def run_pipeline(spark):
    sink = ClickHouseSink()
    kafka_df = read_kafka_stream(spark)

    # Partition Bronze by Kafka metadata without parsing the original payload.
    bronze_df = (
        kafka_df.withColumn("event_date", F.to_date("kafka_timestamp"))
        .withColumn("event_hour", F.date_format("kafka_timestamp", "HH"))
    )
    bronze_query = write_bronze_stream(bronze_df)

    parsed_df = parse_traffic_events(kafka_df)
    streets_df = load_street_dimension(spark)
    valid_df, rejected_df = validate_and_enrich(parsed_df, streets_df)

    rejected_df = prepare_rejected_events(rejected_df)
    rejected_hdfs_query = write_rejected_stream(rejected_df)

    transformed_df = transform_valid_events(
        valid_df, watermark=EVENT_WATERMARK
    )
    events_query = write_clickhouse_stream(transformed_df, sink, "traffic_events")

    aggregates_df = aggregate_traffic_1min(
        transformed_df, window_duration=AGGREGATION_WINDOW
    )
    aggregates_query = write_clickhouse_stream(
        aggregates_df, sink, "traffic_aggregates_1min"
    )
    reject_stats_query = write_clickhouse_stream(
        rejected_df, sink, "pipeline_reject_stats", build_reject_stats
    )

    return [
        bronze_query,
        rejected_hdfs_query,
        events_query,
        aggregates_query,
        reject_stats_query,
    ]


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = create_spark_session()
    try:
        run_pipeline(spark)
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
