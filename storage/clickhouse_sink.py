"""Send UrbanFlow batches to ClickHouse over HTTP."""

import argparse
import hashlib
import json
import logging
import math
import re
import time
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from pyspark.sql import functions as F

from storage import config as storage_config


LOGGER = logging.getLogger(__name__)

EVENT_COLUMNS = (
    "event_id", "event_time", "ingest_time", "city", "region_id", "region_name",
    "street_id", "street_name", "vehicle_count", "average_speed", "traffic_density",
    "occupancy", "weather", "temperature", "precipitation", "free_flow_speed",
    "road_capacity", "speed_drop", "congestion_ratio",
)
AGGREGATE_COLUMNS = (
    "street_id", "region_id", "vehicle_count_sum", "avg_vehicle_count", "avg_speed",
    "avg_density", "max_density", "event_count", "street_name", "region_name",
    "free_flow_speed", "road_capacity", "window_start", "window_end", "speed_drop",
    "traffic_intensity", "updated_at",
)
REJECT_COLUMNS = ("ts", "query_id", "batch_id", "reason", "cnt")
TABLE_COLUMNS = {
    "traffic_events": EVENT_COLUMNS,
    "traffic_aggregates_1min": AGGREGATE_COLUMNS,
    "pipeline_reject_stats": REJECT_COLUMNS,
    "dim_streets": (
        "street_id", "region_id", "region_name", "street_name", "free_flow_speed",
        "road_capacity",
    ),
}
UINT_BITS = {
    "region_id": 8,
    "vehicle_count": 16,
    "street_id": 32,
    "road_capacity": 32,
    "vehicle_count_sum": 32,
    "event_count": 32,
    "cnt": 32,
    "batch_id": 64,
}
FLOAT_FIELDS = frozenset({
    "average_speed", "traffic_density", "occupancy", "temperature", "precipitation",
    "free_flow_speed", "speed_drop", "congestion_ratio", "avg_vehicle_count",
    "avg_speed", "avg_density", "max_density", "traffic_intensity",
})
FLOAT32_MAX = 3.4028234663852886e38
JSON_OPTIONS = {
    "timestampFormat": "yyyy-MM-dd HH:mm:ss.SSSSSS",
    "timeZone": "UTC",
    "ignoreNullFields": "false",
}
RETRYABLE_HTTP = {408, 429, 502, 503, 504}


class ClickHouseSink:
    """Serialize rows, validate the target contract, and send bounded requests."""

    def __init__(self):
        self.url = storage_config.CLICKHOUSE_URL
        parsed = urlsplit(self.url)
        if (
            parsed.scheme not in {"http", "https"} or not parsed.hostname
            or parsed.query or parsed.fragment or parsed.username is not None
        ):
            raise ValueError("CLICKHOUSE_URL must be HTTP(S) without credentials or query parameters.")

        self.database = storage_config.CLICKHOUSE_DATABASE
        self.user = storage_config.CLICKHOUSE_USER
        self.password = storage_config.CLICKHOUSE_PASSWORD
        self.batch_rows = storage_config.CLICKHOUSE_INSERT_BATCH_ROWS
        self.batch_bytes = storage_config.CLICKHOUSE_INSERT_BATCH_BYTES
        self.timeout = storage_config.CLICKHOUSE_HTTP_TIMEOUT_SECONDS
        self.max_attempts = storage_config.CLICKHOUSE_MAX_ATTEMPTS
        self.retry_backoff = storage_config.CLICKHOUSE_RETRY_BACKOFF_SECONDS
        if min(self.batch_rows, self.batch_bytes, self.timeout, self.max_attempts) < 1:
            raise ValueError("ClickHouse row limit, byte limit, timeout, and attempt count must be positive.")
        if not math.isfinite(self.retry_backoff) or self.retry_backoff <= 0:
            raise ValueError("CLICKHOUSE_RETRY_BACKOFF_SECONDS must be a positive finite number.")

    def insert_frame(self, table, frame, query_id, batch_id):
        """Project explicit columns and stream a deterministic batch to the driver."""
        payload = frame.select(
            F.to_json(F.struct(*TABLE_COLUMNS[table]), JSON_OPTIONS).alias("payload")
        ).orderBy("payload")
        self.insert_rows(table, (row.payload for row in payload.toLocalIterator()), query_id, batch_id)

    def insert_rows(self, table, rows, query_id, batch_id):
        columns = TABLE_COLUMNS[table]
        context = f"table={table} query_id={query_id} batch_id={batch_id}"
        started = time.monotonic()
        records = requests = retries = 0
        try:
            for body, row_count in self._chunks(rows, columns):
                retries += self._insert(table, columns, body, query_id, batch_id, requests)
                requests += 1
                records += row_count
        except (ValueError, RuntimeError) as error:
            LOGGER.error(
                "ClickHouse batch failed %s acknowledged_rows=%s requests=%s duration_s=%.3f error=%s",
                context, records, requests, time.monotonic() - started, error,
            )
            raise
        LOGGER.info(
            "ClickHouse batch complete %s acknowledged_rows=%s requests=%s retries=%s duration_s=%.3f",
            context, records, requests, retries, time.monotonic() - started,
        )

    def _chunks(self, rows, columns):
        chunk = bytearray()
        count = 0
        for row in rows:
            values = json.loads(row)
            for column in columns:
                value = values.get(column)
                if value is None:
                    raise ValueError(f"Missing or null value for {column}")
                bits = UINT_BITS.get(column)
                if bits and (type(value) is not int or not 0 <= value < 2**bits):
                    raise ValueError(f"Value for {column} is outside UInt{bits}")
                if column in FLOAT_FIELDS and (
                    type(value) not in (float, int) or not math.isfinite(value)
                    or abs(value) > FLOAT32_MAX
                ):
                    raise ValueError(f"Value for {column} is not a finite Float32")
            line = row.encode("utf-8") + b"\n"
            if len(line) > self.batch_bytes:
                raise ValueError("A JSONEachRow record exceeds CLICKHOUSE_INSERT_BATCH_BYTES.")
            if count == self.batch_rows or len(chunk) + len(line) > self.batch_bytes:
                yield bytes(chunk), count
                chunk.clear()
                count = 0
            chunk.extend(line)
            count += 1
        if count:
            yield bytes(chunk), count

    def _insert(self, table, columns, body, query_id, batch_id, chunk_id):
        # Include the payload hash so a changed chunk cannot suppress new data.
        digest = hashlib.sha256(body).hexdigest()
        token = f"{table}:{query_id}:{batch_id}:{chunk_id}:{digest}"
        query = f"INSERT INTO {table} ({', '.join(columns)}) FORMAT JSONEachRow"
        params = urlencode({
            "database": self.database,
            "query": query,
            "wait_end_of_query": "1",
            "date_time_input_format": "best_effort",
            "async_insert": "0",
            "insert_deduplicate": "1",
            "insert_deduplication_token": token,
            "input_format_null_as_default": "0",
            "input_format_skip_unknown_fields": "0",
        })
        request = Request(
            f"{self.url}/?{params}",
            data=body,
            headers={
                "Content-Type": "application/x-ndjson",
                "X-ClickHouse-User": self.user,
                "X-ClickHouse-Key": self.password,
            },
            method="POST",
        )
        for attempt in range(1, self.max_attempts + 1):
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    body = response.read(4096).strip()
                    error_code = response.headers.get("X-ClickHouse-Exception-Code")
                    if body or error_code not in (None, "0"):
                        raise RuntimeError(f"ClickHouse rejected the insert (code={error_code or 'unknown'}).")
                return attempt - 1
            except HTTPError as error:
                with error:
                    code = error.headers.get("X-ClickHouse-Exception-Code")
                    if code is None:
                        match = re.match(rb"Code: (\d+)", error.read(128))
                        code = match[1].decode("ascii") if match else None
                temporary = error.code in RETRYABLE_HTTP or (error.code == 500 and code is None)
                if not temporary or attempt == self.max_attempts:
                    raise RuntimeError(f"HTTP {error.code}, ClickHouse code={code or 'unknown'}, attempts={attempt}") from error
                cause = f"HTTP {error.code}"
            except (URLError, OSError, HTTPException) as error:
                cause = type(error).__name__
                if attempt == self.max_attempts:
                    raise RuntimeError(f"Connection failed ({cause}, attempts={attempt}).") from error
            LOGGER.warning(
                "ClickHouse retry table=%s query_id=%s batch_id=%s chunk=%s attempt=%s cause=%s",
                table, query_id, batch_id, chunk_id, attempt + 1, cause,
            )
            time.sleep(self.retry_backoff * 2 ** (attempt - 1))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed-dim-streets", action="store_true", help="Load the reference CSV and exit.")
    if not parser.parse_args().seed_dim_streets:
        parser.error("Run python -m spark.stream_job for streaming or use --seed-dim-streets.")

    from spark.config import STREET_DIMENSION_PATH, create_spark_session
    from spark.schemas import STREET_DIMENSION_SCHEMA

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sink = ClickHouseSink()
    spark = create_spark_session()
    try:
        streets = (
            spark.read.option("header", "true").option("mode", "FAILFAST")
            .schema(STREET_DIMENSION_SCHEMA)
            .csv(STREET_DIMENSION_PATH)
        )
        sink.insert_frame("dim_streets", streets, "reference", 0)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
