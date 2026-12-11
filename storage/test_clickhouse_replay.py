"""Integration test: replay a Spark batch after a confirmed ClickHouse insert."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

from pyspark.errors import StreamingQueryException

from spark.config import create_spark_session
from storage.clickhouse_sink import ClickHouseSink, REJECT_COLUMNS, TABLE_COLUMNS


EXPECTED_FAILURE = "TEST_FAILURE_AFTER_CLICKHOUSE_INSERT"


def execute_sql(sink, sql):
    params = urlencode({"database": sink.database, "wait_end_of_query": "1"})
    request = Request(
        f"{sink.url}/?{params}",
        data=sql.encode("utf-8"),
        headers={"X-ClickHouse-User": sink.user, "X-ClickHouse-Key": sink.password},
        method="POST",
    )
    with urlopen(request, timeout=sink.timeout) as response:
        error_code = response.headers.get("X-ClickHouse-Exception-Code")
        if error_code not in (None, "0"):
            raise RuntimeError(f"ClickHouse SQL failed (code={error_code}).")
        return response.read().decode("utf-8").strip()


def main():
    sink = ClickHouseSink()
    query_id = uuid4()
    table = f"urbanflow_replay_test_{query_id.hex}"
    TABLE_COLUMNS[table] = REJECT_COLUMNS
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    seen_batches = []

    try:
        # Plain MergeTree makes a duplicate visible even after background merges.
        execute_sql(sink, f"""
            CREATE TABLE {table}
            (
                ts DateTime64(3, 'UTC'),
                query_id UUID,
                batch_id UInt64,
                reason LowCardinality(String),
                cnt UInt32
            )
            ENGINE = MergeTree
            ORDER BY (query_id, batch_id, reason)
            SETTINGS non_replicated_deduplication_window = 1000
        """)

        with TemporaryDirectory(prefix="urbanflow-replay-") as directory:
            root = Path(directory)
            source = root / "input"
            source.mkdir()
            (source / "event.json").write_text('{"cnt": 3}\n', encoding="utf-8")
            checkpoint = root / "checkpoint"

            def start(fail_after_insert):
                def write_batch(frame, batch_id):
                    seen_batches.append(batch_id)
                    rows = (
                        json.dumps({
                            "ts": "2026-01-01 00:00:00.000",
                            "query_id": str(query_id),
                            "batch_id": batch_id,
                            "reason": "test_reason",
                            "cnt": row.cnt,
                        })
                        for row in frame.select("cnt").toLocalIterator()
                    )
                    sink.insert_rows(table, rows, str(query_id), batch_id)
                    if fail_after_insert:
                        raise RuntimeError(EXPECTED_FAILURE)

                return (
                    spark.readStream.schema("cnt INT").json(str(source))
                    .writeStream.option("checkpointLocation", str(checkpoint))
                    .trigger(availableNow=True)
                    .foreachBatch(write_batch)
                    .start()
                )

            first = start(fail_after_insert=True)
            try:
                if not first.awaitTermination(60):
                    raise TimeoutError("First attempt did not finish.")
                raise AssertionError("The injected failure did not reach Spark.")
            except StreamingQueryException as error:
                if EXPECTED_FAILURE not in str(error):
                    raise
            finally:
                if first.isActive:
                    first.stop()

            count_query = f"SELECT count(), sum(cnt) FROM {table} FORMAT TabSeparated"
            first_result = execute_sql(sink, count_query)
            if first_result != "1\t3":
                raise AssertionError(f"Unexpected result after first insert: {first_result!r}")
            print("First attempt: ClickHouse accepted one row before the injected failure.", flush=True)

            replay = start(fail_after_insert=False)
            try:
                if not replay.awaitTermination(60):
                    raise TimeoutError("Replay did not finish.")
                if replay.id != first.id or seen_batches != [0, 0]:
                    raise AssertionError(f"The same batch did not replay: {seen_batches!r}")
            finally:
                if replay.isActive:
                    replay.stop()

            final_result = execute_sql(sink, count_query)
            if final_result != "1\t3":
                raise AssertionError(f"Replay changed the physical row count or sum: {final_result!r}")
            print("PASS: Spark replayed batch 0; ClickHouse has 1 physical row and sum(cnt)=3.")
    finally:
        try:
            execute_sql(sink, f"DROP TABLE IF EXISTS {table}")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
