markdown
# UrbanFlow - Data Storage Layer (ClickHouse)

This module handles the Analytical Storage Layer for the UrbanFlow project. Processed data from Spark is ingested into ClickHouse to serve fast, low-latency queries for Grafana dashboards.

##  Architecture & Design Decisions
*   Data Types: Used `LowCardinality` for low-diversity strings (e.g., city, weather) and smaller integer types (`UInt8`, `UInt16`) to optimize memory and RAM usage. `Float32` is used for metrics to balance precision and storage.
*   Engines: Used `ReplacingMergeTree` to ensure idempotency (handling duplicate records) and manage dimension updates without heavy `UPDATE` mutations.
*   Partitioning: Monthly partitions (`toYYYYMM`) prevent the "Too many parts" error common in high-throughput streaming.
*   TTL (Tiered Retention): 30 days for heavy raw events, 90 days for lightweight aggregates to optimize disk space while allowing long-term trend analysis.
*   Sorting Keys: `ORDER BY` clauses are optimized for Grafana query patterns (time-series and spatial filtering).

##  Quick Start & Testing

1. Start ClickHouse:

bash
docker compose up -d clickhouse


(Wait 5-10 seconds for the container to initialize and automatically run init.sql).

2. Load Reference Data (dim_streets):


bash
cat data/dim_streets.csv | docker exec -i uf-clickhouse clickhouse-client --user urban --password urban123 --query="INSERT INTO urbanflow.dim_streets (street_id, region_id, region_name, street_name, free_flow_speed, road_capacity) FORMAT CSVWithNames"

# Update city column (not present in CSV)
docker exec -it uf-clickhouse clickhouse-client --user urban --password urban123 -d urbanflow -q "ALTER TABLE dim_streets UPDATE city = 'Tehran' WHERE 1=1"


3. Load Mock Traffic Data (traffic_events):


bash
cat data/traffic_events.jsonl | docker exec -i uf-clickhouse clickhouse-client --user urban --password urban123 --query="INSERT INTO urbanflow.traffic_events FORMAT JSONEachRow" --input_format_allow_errors_num=10


4. Verify Data:


bash
docker exec -it uf-clickhouse clickhouse-client --user urban --password urban123 -d urbanflow -q "SELECT event_id, city, street_name FROM traffic_events LIMIT 5 FORMAT PrettyCompact"



## Storage Layer 

This section handles the loading of the static reference data (`dim_streets`) from the CSV file into ClickHouse. 
*Note: Traffic events (`traffic_events`) are loaded by Spark, but the street dimension is loaded directly by this standalone Python script.*

###  File Structure
The following files were created in the `storage/` directory:

- `ch_client.py`: A lightweight connection layer that reads ClickHouse credentials from environment variables (`CH_HOST`, `CH_PORT`, `CH_USER`, `CH_PASS`). It works seamlessly both on the host machine and inside Docker.
- `load_streets.py`: The main loader script. It performs strict validation, idempotency checks, and uses an atomic swap mechanism to load data.
- `storage_requirements.txt`: Contains the required Python packages (only `clickhouse-connect`).

###  Prerequisites & Installation

1. Make sure ClickHouse is running (via `docker compose up -d`).
2. Create and activate a Python virtual environment:
   
bash
   python3 -m venv venv
   source venv/bin/activate


3. Install the dependencies:
   
bash
   pip install -r storage/storage_requirements.txt
  


How to Run

To load or update the dim_streets table, run the script from the project root:


bash
python3 storage/load_streets.py
`

Key Design Decisions (For Reviewers)

The load_streets.py script was built with data integrity and reliability in mind:

1. Fail-Fast Validation: The entire CSV file (35k+ rows) is strictly validated before touching the database. It checks for duplicates, inconsistent names, invalid ranges (e.g., district_id 1-22), and null values. If a single row is invalid, the script aborts, leaving the existing database untouched.
2. Idempotency (SHA-256): To prevent unnecessary loads, the script calculates the SHA-256 hash of the CSV. It also queries ClickHouse to verify the row count. If the file hasn't changed AND the database has the correct number of rows, it skips the loading process.
3. Atomic Swap (Zero Downtime): Instead of using TRUNCATE or INSERT directly (which leaves the table empty for a few seconds), the script creates a staging table (dim_streets_staging), inserts the new data, and uses EXCHANGE TABLES. This guarantees that Grafana and Spark always see a complete table, even during updates.
4. Environment Agnostic: The database connection is handled via ch_client.py, meaning the script doesn't care if it's executed on the host machine or as a Docker service. It simply connects to CH_HOST.
`
