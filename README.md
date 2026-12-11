# MCI-DE-Bootcamp-Urbanflow


## Simulator to Kafka integration

The existing Traffic Simulator remains a TCP JSON Lines server. The
`simulator-kafka-producer` service runs `spark/kafka_producer.py` as a TCP client
and publishes the original event payloads to the `traffic-events` Kafka topic.
The producer is intentionally kept under `spark/` to keep the repository
structure compact.

Start the infrastructure and the simulator/producer:

```powershell
docker compose up --build -d
```

Inspect the producer:

```powershell
docker compose logs -f simulator-kafka-producer
```

The producer uses `street_id` (string) as the Kafka message key, as specified
in `docs/schema.md`. Kafka's keyed partitioner selects the partition; the
producer does not hard-code a partition from `region_id`.

The root Compose configuration uses the schema's 5% corrupted-event rate and
30–90 second late-event delay. The separate `simulator/docker-compose.yml` is
a standalone simulator-only configuration and is not used when the full stack
is started from the repository root.
