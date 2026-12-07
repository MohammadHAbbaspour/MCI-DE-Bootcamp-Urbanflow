#!/usr/bin/env python3
"""
Load dim_streets into ClickHouse from Tehran_Streets_By_District.csv.

Design rationale (for reviewers):
  - Fail-fast: Validates the entire CSV BEFORE touching the database.
  - Idempotent: SHA-256 guard + row count check prevents unnecessary reloads.
  - Atomic Swap: Uses EXCHANGE TABLES so dashboards never see an empty table.
"""

import csv
import hashlib
import math
import sys
from pathlib import Path

from ch_client import get_client

# --- Configuration ---
BASE_DIR = Path(__file__).resolve().parent.parent
CSV_FILE = BASE_DIR / "data" / "Tehran_Streets_By_District.csv"
HASH_FILE = BASE_DIR / "data" / ".streets_hash"

MAIN_TABLE = "dim_streets"
STAGING_TABLE = "dim_streets_staging"
MAX_DISTRICT_ID = 22  # Multi-city ready: adjust if other cities are added.

COLUMNS = [
    "street_id", "district_id", "district_name",
    "street_name", "free_flow_speed", "road_capacity",
]

def validate_uint(value, column, maximum, line_num):
    try:
        num = int(value)
    except (ValueError, TypeError):
        raise ValueError(f"Line {line_num}: Invalid integer in '{column}': '{value}'")
    if num < 1 or num > maximum:
        raise ValueError(f"Line {line_num}: Out-of-range in '{column}': {num} (expected 1-{maximum})")
    return num

def load_and_validate_csv():
    """Reads and strictly validates the entire CSV. Fails if ANY row is invalid."""
    if not CSV_FILE.exists():
        raise FileNotFoundError(f"CSV not found: {CSV_FILE}")

    rows = []
    seen_keys = set()
    district_names = {}
    street_names = {}

    with CSV_FILE.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        
        # 1. Structure: Exact header match (order-sensitive)
        if reader.fieldnames != COLUMNS:
            raise ValueError(f"Header mismatch.\nExpected: {COLUMNS}\nFound: {reader.fieldnames}")

        for line_num, row in enumerate(reader, start=2):
            # 2. Structure: No empty fields
            for col in COLUMNS:
                if not row.get(col) or not str(row[col]).strip():
                    raise ValueError(f"Line {line_num}: Empty value for '{col}'")

            district_name = row["district_name"].strip()
            street_name = row["street_name"].strip()

            # 3, 4, 5: Types & Ranges
            street_id = validate_uint(row["street_id"], "street_id", 2**32 - 1, line_num)
            district_id = validate_uint(row["district_id"], "district_id", MAX_DISTRICT_ID, line_num)
            road_capacity = validate_uint(row["road_capacity"], "road_capacity", 2**32 - 1, line_num)

            # 6: Float validation
            try:
                speed = float(row["free_flow_speed"])
                if not math.isfinite(speed) or speed <= 0:
                    raise ValueError()
            except (ValueError, TypeError):
                raise ValueError(f"Line {line_num}: Invalid free_flow_speed: '{row['free_flow_speed']}'")

            # 7: Composite Key Uniqueness
            key = (street_id, district_id)
            if key in seen_keys:
                raise ValueError(f"Line {line_num}: Duplicate (street_id, district_id): {key}")
            seen_keys.add(key)

            # 8: District Name Consistency
            if district_id in district_names and district_names[district_id] != district_name:
                raise ValueError(f"Line {line_num}: Inconsistent district_name for ID {district_id}")
            district_names[district_id] = district_name

            # 9: Street Name Consistency
            if street_id in street_names and street_names[street_id] != street_name:
                raise ValueError(f"Line {line_num}: Inconsistent street_name for street_id {street_id}")
            street_names[street_id] = street_name

            rows.append([street_id, district_id, district_name, street_name, speed, road_capacity])

    if not rows:
        raise ValueError("CSV contains no data")
    return rows

def get_file_hash():
    digest = hashlib.sha256()
    with CSV_FILE.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()

def get_table_row_count(client):
    try:
        return client.command(f"SELECT count() FROM {MAIN_TABLE}")
    except Exception:
        return None

def main():
    print("Reading and validating CSV...")
    rows = load_and_validate_csv()
    file_hash = get_file_hash()

    # Idempotency check: Skip if file hasn't changed AND DB has the correct data
    if HASH_FILE.exists() and HASH_FILE.read_text().strip() == file_hash:
        client = get_client()
        db_count = get_table_row_count(client)
        if db_count == len(rows):
            print(f"CSV unchanged and table is up to date ({db_count} rows). Skipping.")
            return
        print(f"CSV unchanged but table has {db_count} rows (expected {len(rows)}). Reloading...")

    print(f"Validated {len(rows)} rows.")

    client = get_client()

    # Verify database engine supports EXCHANGE TABLES
    engine = client.command("SELECT engine FROM system.databases WHERE name = currentDatabase()")
    if engine != "Atomic":
        raise RuntimeError(f"Database engine is {engine}, not Atomic. Cannot EXCHANGE TABLES.")

    # Fetch ORDER BY from the live table to keep staging perfectly in sync
    sorting_key = client.command(
        f"SELECT sorting_key FROM system.tables WHERE name = '{MAIN_TABLE}'"
    )
    if not sorting_key:
        raise RuntimeError(f"Could not determine sorting key for {MAIN_TABLE}")

    print("Creating staging table...")
    client.command(f"DROP TABLE IF EXISTS {STAGING_TABLE}")
    client.command(
        f"CREATE TABLE {STAGING_TABLE} AS {MAIN_TABLE} "
        f"ENGINE = ReplacingMergeTree ORDER BY ({sorting_key})"
    )

    try:
        print("Inserting rows into staging...")
        # Use native clickhouse-connect insert (highly optimized)
        client.insert(STAGING_TABLE, rows, column_names=COLUMNS)

        # Verify row count before swapping
        staging_count = client.command(f"SELECT count() FROM {STAGING_TABLE}")
        if staging_count != len(rows):
            raise RuntimeError(f"Row count mismatch: expected {len(rows)}, got {staging_count}")

        print("Exchanging tables...")
        client.command(f"EXCHANGE TABLES {MAIN_TABLE} AND {STAGING_TABLE}")

        # Save hash ONLY after successful swap
        HASH_FILE.write_text(file_hash + "\n")
        
        client.command(f"DROP TABLE IF EXISTS {STAGING_TABLE}")
        print(f"Successfully loaded {staging_count} rows!")

    except Exception as e:
        # Cleanup staging if something failed before the swap
        print(f"Loading failed: {e}", file=sys.stderr)
        try:
            client.command(f"DROP TABLE IF EXISTS {STAGING_TABLE}")
        except Exception:
            pass
        sys.exit(1)

if __name__ == "__main__":
    main()
