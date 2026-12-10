"""Forward the existing TCP Traffic Simulator stream to Kafka.

The simulator sends one UTF-8 JSON object per line. This producer acts as a TCP
client, preserves each original JSON payload, and publishes it to Kafka.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import time
from collections import deque
from dataclasses import dataclass
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient


LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

SIMULATOR_HOST = os.getenv("SIMULATOR_HOST", "traffic-simulator")
SIMULATOR_PORT = int(os.getenv("SIMULATOR_PORT", "9000"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092",
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")
KAFKA_KEY_FIELD = os.getenv("KAFKA_KEY_FIELD", "street_id")

EXPECTED_PARTITIONS = int(os.getenv("EXPECTED_PARTITIONS", "6"))
EXPECTED_REPLICATION_FACTOR = int(os.getenv("EXPECTED_REPLICATION_FACTOR", "3"))
MIN_INSYNC_REPLICAS = int(os.getenv("MIN_INSYNC_REPLICAS", "2"))

SOCKET_TIMEOUT_SECONDS = float(os.getenv("SOCKET_TIMEOUT_SECONDS", "2"))
RECONNECT_MIN_SECONDS = float(os.getenv("RECONNECT_MIN_SECONDS", "1"))
RECONNECT_MAX_SECONDS = float(os.getenv("RECONNECT_MAX_SECONDS", "30"))
MAX_EVENT_BYTES = int(os.getenv("MAX_EVENT_BYTES", str(1024 * 1024)))

MESSAGE_TIMEOUT_MS = int(os.getenv("MESSAGE_TIMEOUT_MS", "120000"))
MAX_DELIVERY_RETRIES = int(os.getenv("MAX_DELIVERY_RETRIES", "3"))
SHUTDOWN_FLUSH_SECONDS = int(os.getenv("SHUTDOWN_FLUSH_SECONDS", "30"))

_STOP_REQUESTED = False


def _handle_stop_signal(signum, _frame):
    global _STOP_REQUESTED
    _STOP_REQUESTED = True
    logging.info("Received signal %s; shutting down.", signum)


@dataclass
class PendingMessage:
    payload: bytes
    key: Optional[bytes]
    attempt: int = 0


class SimulatorKafkaProducer:
    def __init__(self):
        self.producer = Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "client.id": "urbanflow-simulator-producer",
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 10,
                "batch.size": 65536,
                "message.timeout.ms": MESSAGE_TIMEOUT_MS,
                "request.timeout.ms": 30000,
                "retry.backoff.ms": 500,
                "socket.keepalive.enable": True,
                "queue.buffering.max.messages": 100000,
            }
        )

        # Delivery callbacks execute when poll()/flush() is called. They put
        # failed messages here; retries are submitted by the main thread.
        self.retry_queue: deque[PendingMessage] = deque()
        self.fatal_delivery_error: Optional[str] = None

        self.submitted_count = 0
        self.delivered_count = 0
        self.failed_delivery_count = 0
        self.messages_without_key_count = 0

    def wait_for_kafka(self):
        """Wait until the expected topic metadata and replicas are available."""
        admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
        delay = RECONNECT_MIN_SECONDS

        while not _STOP_REQUESTED:
            try:
                metadata = admin.list_topics(topic=KAFKA_TOPIC, timeout=10)
                topic_metadata = metadata.topics.get(KAFKA_TOPIC)

                if topic_metadata is None or topic_metadata.error is not None:
                    raise RuntimeError(
                        f"Kafka topic {KAFKA_TOPIC!r} is not available."
                    )

                actual_partitions = len(topic_metadata.partitions)
                if actual_partitions != EXPECTED_PARTITIONS:
                    raise ValueError(
                        f"Topic {KAFKA_TOPIC!r} has {actual_partitions} partitions; "
                        f"expected {EXPECTED_PARTITIONS}. Check kafka-init/topic config."
                    )

                wrong_replication = [
                    partition_id
                    for partition_id, partition in topic_metadata.partitions.items()
                    if len(partition.replicas) != EXPECTED_REPLICATION_FACTOR
                ]
                if wrong_replication:
                    raise ValueError(
                        "Unexpected replication factor for partition(s): "
                        f"{wrong_replication}; expected {EXPECTED_REPLICATION_FACTOR}."
                    )

                no_leader = [
                    partition_id
                    for partition_id, partition in topic_metadata.partitions.items()
                    if partition.leader < 0
                ]
                if no_leader:
                    raise RuntimeError(
                        f"Partition(s) without a leader: {no_leader}"
                    )

                low_isr = [
                    partition_id
                    for partition_id, partition in topic_metadata.partitions.items()
                    if len(partition.isrs) < MIN_INSYNC_REPLICAS
                ]
                if low_isr:
                    raise RuntimeError(
                        f"Partition(s) below min ISR {MIN_INSYNC_REPLICAS}: {low_isr}"
                    )

                logging.info(
                    "Kafka ready: topic=%s partitions=%d replication_factor=%d "
                    "min_isr=%d bootstrap=%s",
                    KAFKA_TOPIC,
                    actual_partitions,
                    EXPECTED_REPLICATION_FACTOR,
                    MIN_INSYNC_REPLICAS,
                    KAFKA_BOOTSTRAP_SERVERS,
                )
                return

            except ValueError:
                # A wrong partition/RF configuration is not a transient outage.
                raise
            except Exception as error:
                logging.warning(
                    "Kafka/topic is not ready (%s); retrying in %.1fs.",
                    error,
                    delay,
                )
                time.sleep(delay)
                delay = min(delay * 2, RECONNECT_MAX_SECONDS)

        raise RuntimeError("Shutdown requested while waiting for Kafka.")

    @staticmethod
    def extract_key(payload: bytes) -> Optional[bytes]:
        """Extract street_id as a UTF-8 string key without changing the value.

        Intentionally malformed JSON is still forwarded to Kafka with no key.
        If street_id is present but has an invalid type/value, its textual form
        is used as the key so the original bad event is not silently discarded.
        """
        try:
            event = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None

        if not isinstance(event, dict):
            return None

        street_id = event.get(KAFKA_KEY_FIELD)
        if street_id is None:
            return None

        return str(street_id).encode("utf-8")

    def _delivery_callback(self, message: PendingMessage):
        def callback(error, kafka_message):
            if error is not None:
                self.failed_delivery_count += 1

                if message.attempt < MAX_DELIVERY_RETRIES:
                    self.retry_queue.append(
                        PendingMessage(
                            payload=message.payload,
                            key=message.key,
                            attempt=message.attempt + 1,
                        )
                    )
                    logging.warning(
                        "Kafka delivery failed; retry queued (%d/%d): %s",
                        message.attempt + 1,
                        MAX_DELIVERY_RETRIES,
                        error,
                    )
                else:
                    self.fatal_delivery_error = str(error)
                    logging.error(
                        "Kafka delivery failed after %d retries: %s",
                        message.attempt,
                        error,
                    )
                return

            self.delivered_count += 1
            if self.delivered_count % 100 == 0:
                logging.info(
                    "Kafka delivery progress: delivered=%d failed=%d",
                    self.delivered_count,
                    self.failed_delivery_count,
                )

        return callback

    def _submit(self, message: PendingMessage):
        kwargs = {
            "topic": KAFKA_TOPIC,
            "value": message.payload,
            "on_delivery": self._delivery_callback(message),
        }
        if message.key is not None:
            kwargs["key"] = message.key

        while True:
            try:
                # No explicit partition is supplied: Kafka's keyed partitioner
                # hashes the schema-defined street_id key.
                self.producer.produce(**kwargs)
                self.submitted_count += 1
                self.producer.poll(0)
                self._raise_if_delivery_failed()
                return
            except BufferError:
                # BufferError means this record was not accepted into the
                # producer queue. Poll for completions and retry the same record.
                self.producer.poll(0.1)
                self._raise_if_delivery_failed()

    def _raise_if_delivery_failed(self):
        if self.fatal_delivery_error:
            raise RuntimeError(
                f"Kafka delivery permanently failed: {self.fatal_delivery_error}"
            )

    def _submit_retries(self):
        while self.retry_queue and not self.fatal_delivery_error:
            message = self.retry_queue.popleft()
            try:
                self._submit(message)
            except Exception:
                self.retry_queue.appendleft(message)
                raise

    def publish_line(self, payload: bytes):
        key = self.extract_key(payload)
        if key is None:
            self.messages_without_key_count += 1
            # A missing key is also possible for a syntactically valid but
            # intentionally corrupted event. Keep forwarding the source value.
            logging.debug(
                "No usable %s key found; forwarding the original payload unkeyed.",
                KAFKA_KEY_FIELD,
            )

        self._submit(PendingMessage(payload=payload, key=key))
        self._submit_retries()

    def read_tcp_stream(self, connection: socket.socket):
        """Read newline-delimited records, handling TCP packet fragmentation."""
        connection.settimeout(SOCKET_TIMEOUT_SECONDS)
        buffer = bytearray()

        while not _STOP_REQUESTED:
            try:
                chunk = connection.recv(65536)
            except socket.timeout:
                self.producer.poll(0)
                self._submit_retries()
                self._raise_if_delivery_failed()
                continue

            if not chunk:
                if buffer:
                    logging.warning(
                        "TCP connection closed with %d bytes not terminated by newline; "
                        "the incomplete trailing record was not published.",
                        len(buffer),
                    )
                raise ConnectionError("Simulator closed the TCP connection.")

            buffer.extend(chunk)

            if len(buffer) > MAX_EVENT_BYTES and b"\n" not in buffer:
                raise ValueError(
                    f"TCP record exceeded MAX_EVENT_BYTES={MAX_EVENT_BYTES}."
                )

            while True:
                newline_index = buffer.find(b"\n")
                if newline_index < 0:
                    break

                line = bytes(buffer[:newline_index])
                del buffer[: newline_index + 1]

                # TCP JSONL uses LF; accept CRLF too. Do not re-serialize JSON:
                # the original payload bytes remain the Kafka message value.
                if line.endswith(b"\r"):
                    line = line[:-1]

                if line:
                    if len(line) > MAX_EVENT_BYTES:
                        logging.error(
                            "Skipping oversized TCP record (%d bytes).",
                            len(line),
                        )
                    else:
                        self.publish_line(line)

                self.producer.poll(0)
                self._submit_retries()
                self._raise_if_delivery_failed()

    def run(self):
        self.wait_for_kafka()
        reconnect_delay = RECONNECT_MIN_SECONDS

        while not _STOP_REQUESTED:
            try:
                logging.info(
                    "Connecting to Simulator TCP server %s:%d",
                    SIMULATOR_HOST,
                    SIMULATOR_PORT,
                )
                with socket.create_connection(
                    (SIMULATOR_HOST, SIMULATOR_PORT),
                    timeout=10,
                ) as connection:
                    connection.setsockopt(
                        socket.IPPROTO_TCP, socket.TCP_NODELAY, 1
                    )
                    logging.info("Connected to Traffic Simulator.")
                    reconnect_delay = RECONNECT_MIN_SECONDS
                    self.read_tcp_stream(connection)

            except (OSError, ConnectionError) as error:
                if not _STOP_REQUESTED:
                    logging.warning(
                        "Simulator connection ended (%s); reconnecting in %.1fs.",
                        error,
                        reconnect_delay,
                    )
                    time.sleep(reconnect_delay)
                    reconnect_delay = min(
                        reconnect_delay * 2,
                        RECONNECT_MAX_SECONDS,
                    )

    def shutdown(self):
        """Flush pending Kafka records and retry callback failures on shutdown."""
        logging.info("Flushing Kafka producer...")
        deadline = time.monotonic() + SHUTDOWN_FLUSH_SECONDS

        while time.monotonic() < deadline:
            self.producer.poll(0.1)

            if self.retry_queue and not self.fatal_delivery_error:
                try:
                    self._submit_retries()
                except Exception:
                    logging.exception("Could not resubmit a failed Kafka message.")

            remaining = self.producer.flush(
                max(0.1, min(1.0, deadline - time.monotonic()))
            )
            if remaining == 0 and not self.retry_queue:
                break

        logging.info(
            "Producer stopped: submitted=%d delivered=%d delivery_failures=%d "
            "messages_without_key_or_invalid_json=%d pending=%d",
            self.submitted_count,
            self.delivered_count,
            self.failed_delivery_count,
            self.messages_without_key_count,
            len(self.retry_queue),
        )


def main():
    logging.basicConfig(
        level=LOG_LEVEL,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    signal.signal(signal.SIGINT, _handle_stop_signal)
    signal.signal(signal.SIGTERM, _handle_stop_signal)

    app = SimulatorKafkaProducer()
    try:
        app.run()
    except ValueError as error:
        logging.critical("%s", error)
        raise SystemExit(2)
    except Exception:
        logging.exception("Simulator Kafka Producer stopped unexpectedly.")
        raise SystemExit(1)
    finally:
        app.shutdown()


if __name__ == "__main__":
    main()
