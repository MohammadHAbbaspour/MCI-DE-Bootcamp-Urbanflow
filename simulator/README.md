# UrbanFlow – TCP Traffic Simulator

The UrbanFlow Traffic Simulator generates synthetic traffic events for Tehran and streams them to connected clients over TCP. It is currently independent of Apache Kafka; Kafka integration is not included in this component.

## 1. Features

- Generates structured traffic events using the Tehran streets dataset.
- Simulates traffic patterns based on time of day and weather conditions.
- Generates normal, corrupted, duplicate, and late events for downstream data-quality testing.
- Streams events to one or more TCP clients using UTF-8 JSON Lines (JSONL / NDJSON).
- Runs in Docker without mounting the streets dataset as a volume.

## 2. Project structure

```text
simulator/
├── data/
│   └── Tehran_Streets_By_District.csv
├── traffic_simulator.py
├── tcp_client_test.py
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
└── README.md
```

The Dockerfile copies the `data/` directory into the image at build time. The dataset is not mounted as a Docker volume.

## 3. Requirements

- Docker Engine
- Docker Compose v2 (`docker compose`)
- Python 3 on the host machine if you want to run `tcp_client_test.py` outside Docker

The simulator uses only the Python standard library. No `pip install` step is required.

## 4. Prepare the streets dataset

Place the Tehran streets dataset at:

```text
data/Tehran_Streets_By_District.csv
```

The Docker image contains it at:

```text
/data/Tehran_Streets_By_District.csv
```

The loader also supports JSON and GeoJSON input files when running the Python script directly. The dataset must provide these four values:

| Required value | Accepted column names |
|---|---|
| Street ID | `street_id`, `id`, `شناسه_خیابان` |
| Street name | `street_name`, `name`, `نام_خیابان` |
| Region ID | `region_id`, `district_id`, `شماره_منطقه` |
| Region name | `region_name`, `district_name`, `نام_منطقه` |

Street and region IDs must be integer-valued. Names must not be empty. Each `street_id` must refer consistently to one street name, and each `region_id` must refer consistently to one region name. A street that belongs to multiple regions can appear in multiple rows with the same street ID and name.

**Important:** Since the dataset is copied into the Docker image during build, rebuild the image after changing the dataset.

## 5. Build and start the simulator

Run these commands from the directory containing `Dockerfile` and `docker-compose.yml`:

```bash
docker compose up --build -d
```

Check the container status:

```bash
docker compose ps
```

Follow the simulator logs:

```bash
docker compose logs -f traffic-simulator
```

At startup, the logs include the loaded street-row count and configured event rates. For the default rates, the rate log is similar to:

```text
Event rates: normal=85.0%, corrupted=10.0%, duplicate=3.0%, late=2.0%.
```

The number of loaded street-region rows depends on the input dataset.

## 6. Connect a TCP client

The TCP server listens on port `9000` inside the container. The current Compose configuration publishes it on host port `8000`:

```yaml
ports:
  - "8000:9000"
```

The mapping format is `HOST_PORT:CONTAINER_PORT`.

Open another terminal on the host machine and run:

```bash
python tcp_client_test.py --host 127.0.0.1 --port 8000
```

The test client connects to the server, reads incoming JSON lines, parses them, and prints each event in an indented format. Stop the client with `Ctrl+C`.

If host port `8000` is already in use, change the left side of the Compose mapping, for example to `8001:9000`, and connect the client to port `8001`. The container-side port remains `9000` unless the simulator's `--port` argument is also changed.

### Client connection behavior

- The simulator waits for at least one TCP client before generating events.
- Multiple clients can connect simultaneously.
- Each event is broadcast to all clients connected at that moment.
- A disconnected client is removed from the connected-client list.
- If all clients disconnect, event generation pauses until another client connects.

## 7. Event schema

Each event is a JSON object with the following fields:

| Field | Type | Description / valid range |
|---|---|---|
| `event_id` | string | Unique event identifier in the form `evt_<16 hex characters>` for normal valid events |
| `event_time` | string | Event time in ISO-8601 UTC format, for example `2026-12-04T12:30:00Z` |
| `city` | string | City name (`Tehran`) |
| `region_id` | integer | Region ID from the streets dataset |
| `region_name` | string | Region name matching `region_id` |
| `street_id` | integer | Street ID from the streets dataset |
| `street_name` | string | Street name matching `street_id` |
| `vehicle_count` | integer | Vehicle count in the sampling interval; valid range: 0–2000 |
| `average_speed` | number | Average speed in km/h; valid range: 0–200 |
| `traffic_density` | number | Traffic density; valid range: 0–1 |
| `occupancy` | number | Road occupancy ratio; valid range: 0–1 |
| `weather` | string | One of `Sunny`, `Cloudy`, `Rainy`, or `Snowy` |
| `temperature` | number | Temperature in Celsius; valid range: -50–60 |
| `precipitation` | number | Precipitation in millimeters; valid range: 0–200 |

The normal event generator uses the streets dataset for street and region information and generates traffic and weather values within the documented ranges. Corrupted events intentionally violate one validation rule; therefore, they may contain an invalid value, an inconsistent related field, a missing field, or an incorrect data type.

## 8. Event categories and default rates

The simulator uses these default generation probabilities:

| Category | Default rate | Behavior |
|---|---:|---|
| Normal | 85% | A new valid event with a current `event_time` |
| Corrupted | 10% | A new event with intentionally invalid data |
| Duplicate | 3% | A previously emitted normal event is sent again with the same `event_id` and identical payload |
| Late | 2% | A new otherwise-valid event is sent with an older `event_time` |

The three configured non-normal rates are mutually exclusive generation choices. The remaining probability is assigned to normal events:

```text
normal_rate = 1 - bad_rate - duplicate_rate - late_rate
```

For the defaults:

```text
normal_rate = 1 - 0.10 - 0.03 - 0.02 = 0.85 (85%)
```

The configured rates are probabilities, not an exact quota for every batch. Observed percentages can differ in a small batch and generally approach the configured probabilities as more events are generated.

The first emitted event is always normal so that a previous event is available as a source for duplicate generation. Therefore, the observed proportions in a very small run can differ slightly from the configured probabilities.

### 8.1 Corrupted events

The simulator intentionally introduces a validation problem, such as:

- Invalid `event_id` format
- Invalid `event_time`
- Empty city name
- Region or street name inconsistent with its ID
- Numeric values outside their valid ranges
- Weather and precipitation inconsistency
- Missing required field
- Incorrect field data type

A corrupted event is generated through the corrupted-event path; it is not also selected through the duplicate or late generation paths.

### 8.2 Duplicate events

A duplicate is an exact re-send of a previously emitted normal event. Its `event_id` and all payload fields remain unchanged. The simulator selects the source from its recent history of original normal events (up to the latest 1,000 retained events).

The JSON payload does not contain a separate `duplicate` flag because that field is not part of the event schema. Downstream processing can identify duplicates by detecting a repeated `event_id`.

Because a duplicate preserves the original `event_time`, it may also appear old to a downstream event-time or watermark rule if enough time has passed since the original event. The simulator's category counters classify it as a duplicate based on how it was generated; a downstream processor may apply additional lateness rules to it.

### 8.3 Late events

A late event is a new event with a unique ID and otherwise-valid fields, but its `event_time` is moved into the past by a random offset. By default, the offset is between 60 and 600 seconds (1–10 minutes).

The event is sent immediately. The simulator does not sleep for the late-event offset and does not add a `late` marker to the JSON. A downstream processor can detect lateness by comparing `event_time` with the event's arrival or processing time and applying its configured watermark policy.

## 9. Command-line arguments

The following arguments are supported by `traffic_simulator.py`:

| Argument | Default | Description |
|---|---:|---|
| `--streets-file` | `Tehran_Streets_By_District.csv` | Path to the streets dataset. In Docker, the configured path is `/data/Tehran_Streets_By_District.csv`. |
| `--interval` | `1.0` | Delay between emitted events, in seconds. `0` means no intentional delay. |
| `--count` | `0` | Number of events to generate. `0` means unlimited generation. |
| `--bad-rate` | `0.10` | Probability of generating a corrupted event. |
| `--duplicate-rate` | `0.03` | Probability of re-sending a previous normal event. |
| `--late-rate` | `0.02` | Probability of generating a late event. |
| `--late-min-delay` | `60` | Minimum amount by which a late event's `event_time` is moved into the past, in seconds. |
| `--late-max-delay` | `600` | Maximum amount by which a late event's `event_time` is moved into the past, in seconds. |
| `--seed` | `None` | Optional integer random seed for repeatable random choices. |
| `--host` | `0.0.0.0` | Network interface on which the TCP server listens. |
| `--port` | `9000` | TCP port on which the server listens inside the container. |

Validation rules:

- `--interval` and `--count` must be zero or positive.
- Each of `--bad-rate`, `--duplicate-rate`, and `--late-rate` must be between `0` and `1`.
- The sum of the three rates must not exceed `1`.
- Late-event delay values must be positive, and `--late-max-delay` must be greater than or equal to `--late-min-delay`.
- `--port` must be between `1` and `65535`.

### 9.1 Change the event rates in Docker

The default arguments are defined by the Dockerfile `CMD`. You can override them in `docker-compose.yml` by adding a `command` section to the `traffic-simulator` service. When you add `command`, it replaces the Dockerfile `CMD`, so include every argument you want to keep.

Example: generate approximately 20 events per second while keeping the default data-quality rates:

```yaml
services:
  traffic-simulator:
    # Keep the existing build, container_name, restart, init, ports, and logging settings.
    command:
      - --streets-file
      - /data/Tehran_Streets_By_District.csv
      - --interval
      - "0.05"
      - --count
      - "0"
      - --bad-rate
      - "0.10"
      - --duplicate-rate
      - "0.03"
      - --late-rate
      - "0.02"
      - --late-min-delay
      - "60"
      - --late-max-delay
      - "600"
      - --host
      - 0.0.0.0
      - --port
      - "9000"
```

The approximate target rate is `1 / interval`. For example, `--interval 0.05` targets about 20 events per second. The actual rate depends on event generation, TCP sending, connected clients, and host resources. With `--interval 0`, there is no intentional sleep between events; the simulator runs as fast as the system and clients allow.

After changing the Dockerfile, Python code, or copied dataset, rebuild and recreate the container:

```bash
docker compose up --build -d
```

### 9.2 Run the simulator directly with Python

If you want to run the simulator outside Docker, an example command is:

```bash
python traffic_simulator.py \
  --streets-file data/Tehran_Streets_By_District.csv \
  --interval 1 \
  --count 0 \
  --bad-rate 0.10 \
  --duplicate-rate 0.03 \
  --late-rate 0.02 \
  --late-min-delay 60 \
  --late-max-delay 600 \
  --host 0.0.0.0 \
  --port 9000
```

In this case, connect the test client to the machine and port on which the simulator is listening. If the client runs on the same machine, use `127.0.0.1:9000`.

## 10. TCP message format

The transport protocol is TCP and the message format is UTF-8 JSON Lines (JSONL / NDJSON). Each event is serialized as one compact JSON object followed by a newline (`\n`). The newline is the record delimiter; TCP itself is a byte stream and does not preserve application message boundaries.

Example of a normal event:

```json
{"event_id":"evt_1234567890abcdef","event_time":"2026-12-04T12:30:00Z","city":"Tehran","region_id":1,"region_name":"Region 1","street_id":125,"street_name":"Example Street","vehicle_count":350,"average_speed":42.5,"traffic_density":0.62,"occupancy":0.55,"weather":"Cloudy","temperature":18.5,"precipitation":0.0}
```

The street and region values in actual events come from the supplied dataset. The example values are illustrative only.

## 11. Logs and generation summary

The simulator logs the configured event rates at startup. For each event successfully broadcast to at least one client, it logs the generated category, event ID, and number of clients that received it. Example:

```text
Streamed duplicate event evt_1234567890abcdef to 1 client(s).
```

When the generation loop completes (for example, when `--count` is reached) or a handled `Ctrl+C` interrupts the process, the simulator prints a summary containing:

- Total number of generated events
- Count of normal, corrupted, duplicate, and late events
- Observed percentage of each category

The summary counts generated events, not the total number of client deliveries. If an event is broadcast to three clients, it is still counted as one generated event.

## 12. Stop and manage the container

Stop and remove the container and Compose network:

```bash
docker compose down
```

Restart the service:

```bash
docker compose restart traffic-simulator
```

Follow logs:

```bash
docker compose logs -f traffic-simulator
```

Rebuild after code or dataset changes:

```bash
docker compose up --build -d
```

## 13. Scope and next integration stage

This component currently includes:

- Synthetic Tehran traffic event generation
- Normal, corrupted, duplicate, and late event simulation
- TCP server and broadcast to multiple connected clients
- Docker image and Docker Compose configuration
- A TCP client for local testing

Kafka integration is **not** included. In a later stage, a separate Kafka producer can consume this TCP stream and publish the received JSON events to Kafka without coupling Kafka code to the simulator.
