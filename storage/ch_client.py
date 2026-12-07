import os
import clickhouse_connect

def get_client():
    """Create and return a ClickHouse client using environment variables."""
    return clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "localhost"),
        port=int(os.getenv("CH_PORT", "8123")),
        username=os.getenv("CH_USER", "urban"),
        password=os.getenv("CH_PASS", "urban123"),
        database=os.getenv("CH_DB", "urbanflow"),
    )
