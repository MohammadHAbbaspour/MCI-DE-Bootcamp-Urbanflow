# UrbanFlow – Traffic Data Simulator

The Traffic Simulator generates synthetic traffic events for Tehran and streams them to connected clients over TCP.

This component is independent of Kafka. It only generates events and exposes them through a TCP server. A separate application can consume this stream in a later project stage.

## 1. Project structure

The simulator directory should have the following structure:

```text
DataGen/
├── data/
│   └── Tehran_Streets_By_District.csv
├── traffic_simulator.py
├── tcp_client_test.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

The streets dataset is copied into the Docker image during the image build. It is not mounted as a volume.

## 2. Requirements

Install or make sure the following tools are available:

- Docker
- Docker Compose v2 (`docker compose`)
- Python 3.10+ on the host machine if you want to run `tcp_client_test.py` outside Docker

The simulator itself uses only the Python standard library. No `pip install` step is required.

## 3. Prepare the streets dataset

Place the Tehran streets dataset in the `data/` directory and use this filename:

```text
data/Tehran_Streets_By_District.csv
```

The Dockerfile expects this path:

```dockerfile
COPY data/ /data/
```

The default simulator command refers to it as:

```text
/data/Tehran_Streets_By_District.csv
```

The input loader supports CSV, JSON, and GeoJSON files. The dataset must provide these four values for each street-region row:

| Required value | Accepted column names                                     |
| -------------- | --------------------------------------------------------- |
| Street ID      | `street_id`, `id`, `شناسه_خیابان`        |
| Street name    | `street_name`, `name`, `نام_خیابان`        |
| Region ID      | `region_id`, `district_id`, `شماره_منطقه` |
| Region name    | `region_name`, `district_name`, `نام_منطقه` |

IDs must be integer-valued. Street and region names must not be empty. A street that belongs to multiple regions can appear in multiple rows, as long as its ID always refers to the same street name.

> **Important:** Because the dataset is copied into the image, rebuild the image after changing the dataset.

## 4. Build and start the simulator

Run these commands from the `simulator/` directory:

```bash
docker compose up --build -d
```

This command builds the image if necessary, creates the container, and starts it in the background.

Check the container status:

```bash
docker compose ps
```

View simulator logs:

```bash
docker compose logs -f traffic-simulator
```

At startup, the logs should include messages similar to:

```text
Loaded 35864 street-region rows.
TCP server is listening on 0.0.0.0:9000
Waiting for at least one TCP client to connect.
```

The number of loaded rows depends on the streets dataset.

## 5. Network and port configuration

The TCP server listens on port `9000` inside the container. It uses `0.0.0.0` as its default listening host so it can accept connections through the container network.

The host port is configured in `docker-compose.yml`:

```yaml
ports:
  - "8000:9000"
```

The format is:

```text
HOST_PORT:CONTAINER_PORT
```

In this example:

- Host port: `8000`
- Container port: `9000`

A client running on the same host machine must connect to `127.0.0.1:8000`.

If host port `8000` is already in use, choose another available host port, for example:

```yaml
ports:
  - "8001:9000"
```

Then connect the client to port `8001`. The container-side port remains `9000`; it only needs to change if the simulator's `--port` setting is changed too.

## 6. Test the TCP stream

Open a second terminal on the host machine and run:

```bash
python tcp_client_test.py --host 127.0.0.1 --port 8000
```

Use the host port from the left side of the `ports` mapping. For example, if the Compose file contains `"8001:9000"`, use `--port 8001`.

The test client:

1. Connects to the simulator over TCP.
2. Reads the incoming stream line by line.
3. Parses each line as JSON.
4. Prints each event in a readable, indented format.

Stop the client with `Ctrl+C`.

### TCP message format

The transport protocol is TCP and each event is sent as a UTF-8 JSON Lines (JSONL / NDJSON) message.

Every event is serialized as one compact JSON object followed by a newline (`\n`). The newline is the record delimiter; TCP itself is a byte stream and does not preserve message boundaries.

Example:

```json
{"event_id":"evt_1234567890abcdef","event_time":"2026-12-03T12:20:30Z","city":"Tehran","region_id":1,"region_name":"Region 1","street_id":125,"street_name":"Example Street","vehicle_count":350,"average_speed":42.5,"traffic_density":0.62,"occupancy":0.55,"weather":"Cloudy","temperature":18.5,"precipitation":0.0}
```

The actual street IDs and names come from the supplied dataset.

### Client connection behavior

- The simulator supports multiple simultaneous TCP clients.
- Each generated event is broadcast to all clients connected at that moment.
- The simulator waits for at least one client before generating events.
- If a client disconnects, it is removed from the connected-client list.
- If all clients disconnect, event generation pauses until another client connects.

## 7. Simulator command-line arguments

The following arguments are supported by `traffic_simulator.py`.

| Argument           |                            Default | Description                                                                                                                             |
| ------------------ | ---------------------------------: | --------------------------------------------------------------------------------------------------------------------------------------- |
| `--streets-file` | `Tehran_Streets_By_District.csv` | Path to the streets dataset. In Docker, the default command uses `/data/Tehran_Streets_By_District.csv`.                              |
| `--interval`     |                            `1.0` | Delay in seconds between generated events. Use `0` to generate events without an intentional delay.                                   |
| `--count`        |                              `0` | Maximum number of events to generate. `0` means unlimited generation.                                                                 |
| `--bad-rate`     |                           `0.05` | Probability of generating an invalid event. Must be between `0` and `1`. For example, `0.05` means a 5% probability.              |
| `--seed`         |                           `None` | Optional integer random seed. Set it to a fixed value to make random choices repeatable between runs with the same code and input data. |
| `--host`         |                        `0.0.0.0` | Network interface on which the TCP server listens. Use `0.0.0.0` inside Docker to accept connections through the container network.   |
| `--port`         |                           `9000` | TCP port on which the simulator listens inside the container. Must be between `1` and `65535`.                                      |

### Examples

Generate one event every two seconds, indefinitely, with a 5% invalid-event probability:

```bash
python traffic_simulator.py \
  --streets-file data/Tehran_Streets_By_District.csv \
  --interval 2 \
  --count 0 \
  --bad-rate 0.05 \
  --host 0.0.0.0 \
  --port 9000
```

Generate a maximum of 1,000 events with a 10% invalid-event probability:

```bash
python traffic_simulator.py \
  --streets-file data/Tehran_Streets_By_District.csv \
  --interval 1 \
  --count 1000 \
  --bad-rate 0.10 \
  --seed 42 \
  --host 0.0.0.0 \
  --port 9000
```

These examples show the simulator arguments. When running in Docker, the dataset path must be the path inside the container, and the TCP port must match the container-side port published by Compose.

### How to change Docker runtime arguments

The default arguments are defined by `CMD` in the Dockerfile. You can override them by adding a `command` section to `docker-compose.yml`.

For example:

```yaml
services:
  traffic-simulator:
    # Keep the existing build, container_name, ports, and logging settings.
    command:
      - --streets-file
      - /data/Tehran_Streets_By_District.csv
      - --interval
      - "2"
      - --count
      - "1000"
      - --bad-rate
      - "0.10"
      - --host
      - 0.0.0.0
      - --port
      - "9000"
```

When `command` is specified in Compose, it replaces the Dockerfile's `CMD`. Include every argument you want to keep.

After changing the Dockerfile, Python code, or copied dataset, rebuild and recreate the container:

```bash
docker compose up --build -d
```

## 8. Valid and invalid events

The simulator creates valid events by default and intentionally corrupts some events according to `--bad-rate`.

Examples of intentional invalid data include:

- Invalid `event_id` format
- Invalid `event_time`
- Empty `city`
- Unknown or mismatched region or street name
- Numeric values outside their expected ranges
- Invalid weather value or inconsistent weather and precipitation
- Missing required field
- Incorrect field data type
- Occasional repetition of a previous valid event ID

The `--bad-rate` argument controls the probability of entering the invalid-event generation path. It is a generation probability, not a guarantee that every fixed-size batch will contain exactly that percentage of invalid records.

## 9. Stop and manage the container

Stop and remove the Compose container and network:

```bash
docker compose down
```

Restart the service:

```bash
docker compose restart traffic-simulator
```

Follow the logs:

```bash
docker compose logs -f traffic-simulator
```

Rebuild after code or dataset changes:

```bash
docker compose up --build -d
```

## 10. Scope of this component

This component currently includes:

- Synthetic Tehran traffic event generation
- Valid and intentionally invalid event generation
- TCP server for streaming events
- Broadcast to multiple connected TCP clients
- Docker image and Docker Compose configuration
- A small TCP client for local testing

Kafka integration is **not** included in this component. A separate consumer/producer application can connect to this TCP stream in a later stage.
