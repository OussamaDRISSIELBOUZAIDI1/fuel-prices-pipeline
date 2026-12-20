import uuid
from collections.abc import Iterator

import psycopg
import pytest

from fuel_ingestion.config import load_settings
from fuel_ingestion.load import create_raw_schema


@pytest.fixture
def warehouse() -> Iterator[psycopg.Connection]:
    """Connection to the local warehouse; everything a test does is rolled back afterwards."""
    try:
        conn = psycopg.connect(**load_settings().connection_kwargs())
    except (RuntimeError, psycopg.OperationalError) as exc:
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
