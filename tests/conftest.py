import os
import uuid
from collections.abc import Iterator

import psycopg
import pytest
from dotenv import load_dotenv

from fuel_ingestion.load import create_raw_schema


@pytest.fixture
def warehouse() -> Iterator[psycopg.Connection]:
    """Connection to the local warehouse; everything a test does is rolled back afterwards."""
    load_dotenv()
    try:
        conn = psycopg.connect(
            host=os.getenv("WAREHOUSE_HOST", "127.0.0.1"),
            port=os.getenv("POSTGRES_HOST_PORT", "5432"),
            dbname=os.getenv("WAREHOUSE_DB", "fuel_dw"),
            user=os.getenv("WAREHOUSE_USER", "fuel"),
            password=os.getenv("WAREHOUSE_PASSWORD"),
            connect_timeout=3,
        )
    except psycopg.OperationalError as exc:
        pytest.skip(f"warehouse not reachable (start it with `docker compose up -d`): {exc}")
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.fixture
def raw_schema(warehouse: psycopg.Connection) -> str:
    """A throwaway raw schema with a unique name, so tests never touch real data."""
    schema = f"test_raw_{uuid.uuid4().hex[:8]}"
    create_raw_schema(warehouse, schema)
    return schema
