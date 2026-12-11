"""Environment settings for the UrbanFlow ClickHouse sink."""

import os


# CLICKHOUSE_URL overrides the host and port and can select HTTPS.
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = os.getenv("CLICKHOUSE_PORT", "8123")
CLICKHOUSE_URL = os.getenv(
    "CLICKHOUSE_URL", f"http://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}"
).rstrip("/")
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "urbanflow")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")

# Both limits apply to each HTTP request.
CLICKHOUSE_INSERT_BATCH_ROWS = int(os.getenv("CLICKHOUSE_INSERT_BATCH_ROWS", "5000"))
CLICKHOUSE_INSERT_BATCH_BYTES = int(os.getenv("CLICKHOUSE_INSERT_BATCH_BYTES", "4194304"))
CLICKHOUSE_HTTP_TIMEOUT_SECONDS = int(os.getenv("CLICKHOUSE_HTTP_TIMEOUT_SECONDS", "30"))
CLICKHOUSE_MAX_ATTEMPTS = int(os.getenv("CLICKHOUSE_MAX_ATTEMPTS", "3"))
CLICKHOUSE_RETRY_BACKOFF_SECONDS = float(os.getenv("CLICKHOUSE_RETRY_BACKOFF_SECONDS", "1"))

# An unset override uses Spark's existing streaming trigger.
CLICKHOUSE_TRIGGER_INTERVAL = os.getenv("CLICKHOUSE_TRIGGER_INTERVAL")
