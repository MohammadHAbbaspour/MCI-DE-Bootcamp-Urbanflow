"""Environment-driven configuration for the UrbanFlow Spark job."""

import os


# Names below match the environment variables in docker-compose.yml.
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")

HDFS_BASE_PATH = os.getenv(
    "HDFS_BASE", "hdfs://namenode:9000/urbanflow"
).rstrip("/")
HDFS_BRONZE_PATH = f"{HDFS_BASE_PATH}/bronze/traffic_events"
HDFS_REJECTED_PATH = f"{HDFS_BASE_PATH}/rejected/invalid_events"

CHECKPOINT_BASE_PATH = f"{HDFS_BASE_PATH}/checkpoints"
CHECKPOINT_RAW_PATH = f"{CHECKPOINT_BASE_PATH}/hdfs_raw"
CHECKPOINT_REJECTED_PATH = f"{CHECKPOINT_BASE_PATH}/hdfs_rejected"
CHECKPOINT_EVENTS_PATH = f"{CHECKPOINT_BASE_PATH}/clickhouse_events"
CHECKPOINT_AGGREGATES_PATH = f"{CHECKPOINT_BASE_PATH}/clickhouse_aggregates"
CHECKPOINT_PIPELINE_REJECTS_PATH = (
    f"{CHECKPOINT_BASE_PATH}/clickhouse_pipeline_rejects"
)

CLICKHOUSE_URL = os.getenv("CH_URL", "http://clickhouse:8123").rstrip("/")
CLICKHOUSE_DATABASE = os.getenv("CH_DB", "urbanflow")
CLICKHOUSE_USER = os.getenv("CH_USER", "urban")
CLICKHOUSE_PASSWORD = os.getenv("CH_PASSWORD", "urban123")

STREET_DIMENSION_PATH = os.getenv(
    "STREETS_CSV", "/opt/app/data/dim_streets.csv"
)

STREAMING_TRIGGER_INTERVAL = os.getenv(
    "STREAMING_TRIGGER_INTERVAL", "10 seconds"
)
EVENT_WATERMARK = os.getenv("EVENT_WATERMARK", "2 minutes")
AGGREGATION_WINDOW = os.getenv("AGGREGATION_WINDOW", "1 minute")
CLICKHOUSE_BATCH_SIZE = int(os.getenv("CLICKHOUSE_BATCH_SIZE", "1000"))

SPARK_APP_NAME = os.getenv(
    "SPARK_APP_NAME", "UrbanFlowTrafficPipeline"
)
SPARK_SHUFFLE_PARTITIONS = os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")


def create_spark_session():
    """Create the Spark session with UTC timestamps and project settings."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(SPARK_APP_NAME)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
