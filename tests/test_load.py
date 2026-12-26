from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg import sql

from fuel_ingestion.load import create_raw_schema, last_as_of, load_xml

pytestmark = pytest.mark.integration

SAMPLE = Path(__file__).parent / "fixtures" / "sample_prices.xml"
AS_OF = datetime(2026, 12, 20, 12, 0)


def _load(conn, schema, as_of=AS_OF):
    return load_xml(conn, SAMPLE, source="test", as_of=as_of, schema=schema)


def _fetch(conn, query, schema, params=()):
    return conn.execute(sql.SQL(query).format(schema=sql.Identifier(schema)), params).fetchall()


def test_creates_the_raw_tables(warehouse, raw_schema):
    rows = warehouse.execute(
        "select table_name from information_schema.tables where table_schema = %s", (raw_schema,)
    ).fetchall()
    assert {name for (name,) in rows} == {"load_log", "price_declarations", "stations"}


def test_schema_creation_is_idempotent(warehouse, raw_schema):
    create_raw_schema(warehouse, raw_schema)  # second run must not fail


def test_loads_every_declaration_and_station(warehouse, raw_schema):
    result = _load(warehouse, raw_schema)

    assert (result.declarations_read, result.declarations_inserted, result.stations_read) == (7, 7, 4)
    assert _fetch(warehouse, "select count(*) from {schema}.price_declarations", raw_schema) == [(7,)]
    assert _fetch(warehouse, "select count(*) from {schema}.stations", raw_schema) == [(4,)]


def test_loading_the_same_file_twice_adds_nothing(warehouse, raw_schema):
    _load(warehouse, raw_schema)
    second = _load(warehouse, raw_schema)

    assert (second.declarations_read, second.declarations_inserted) == (7, 0)
    assert _fetch(warehouse, "select count(*) from {schema}.price_declarations", raw_schema) == [(7,)]
    assert _fetch(warehouse, "select count(*) from {schema}.stations", raw_schema) == [(4,)]


def test_stores_values_exactly(warehouse, raw_schema):
    _load(warehouse, raw_schema)

    assert _fetch(
        warehouse,
        "select price, declared_at from {schema}.price_declarations where station_id = 75015001",
        raw_schema,
    ) == [(Decimal("0.999"), datetime(2007, 1, 4, 18, 43, 38))]
    assert _fetch(
        warehouse,
        "select city, latitude, road_type from {schema}.stations where station_id = 1000007",
        raw_schema,
    ) == [("Saint-Denis-lès-Bourg", pytest.approx(46.221), "R")]


def test_records_each_run_in_load_log(warehouse, raw_schema):
    first = _load(warehouse, raw_schema)
    second = _load(warehouse, raw_schema)

    rows = _fetch(
        warehouse,
        "select load_id, declarations_inserted, finished_at is not null "
        "from {schema}.load_log order by load_id",
        raw_schema,
    )
    assert rows == [(first.load_id, 7, True), (second.load_id, 0, True)]


def test_every_row_points_to_the_load_that_brought_it(warehouse, raw_schema):
    first = _load(warehouse, raw_schema)
    _load(warehouse, raw_schema)

    assert _fetch(warehouse, "select distinct load_id from {schema}.price_declarations", raw_schema) == [
        (first.load_id,)
    ]


def test_an_older_file_never_overwrites_a_newer_station_description(warehouse, raw_schema):
    _load(warehouse, raw_schema, as_of=datetime(2026, 12, 20))
    warehouse.execute(
        sql.SQL("update {schema}.stations set city = 'Newer name' where station_id = 1000007").format(
            schema=sql.Identifier(raw_schema)
        )
    )

    _load(warehouse, raw_schema, as_of=datetime(2025, 12, 31))  # e.g. a backfill of last year's archive
    city_query = "select city from {schema}.stations where station_id = 1000007"
    assert _fetch(warehouse, city_query, raw_schema) == [("Newer name",)]

    _load(warehouse, raw_schema, as_of=datetime(2026, 12, 21))  # a newer file does update it
    assert _fetch(warehouse, city_query, raw_schema) == [("Saint-Denis-lès-Bourg",)]


def test_last_as_of_is_none_before_any_load(warehouse, raw_schema):
    assert last_as_of(warehouse, "annee", raw_schema) is None


def test_last_as_of_is_the_most_recent_load_of_that_source_only(warehouse, raw_schema):
    load_xml(warehouse, SAMPLE, source="annee", as_of=datetime(2026, 12, 20), schema=raw_schema)
    load_xml(warehouse, SAMPLE, source="annee", as_of=datetime(2026, 12, 21), schema=raw_schema)
    load_xml(warehouse, SAMPLE, source="instantane", as_of=datetime(2026, 12, 22), schema=raw_schema)

    assert last_as_of(warehouse, "annee", raw_schema) == datetime(2026, 12, 21)


def test_last_as_of_takes_the_most_recent_of_several_sources(warehouse, raw_schema):
    # The bookmark of the daily reconciliation looks at yearly loads and archive loads together.
    load_xml(warehouse, SAMPLE, source="annee", as_of=datetime(2025, 12, 31), schema=raw_schema)
    load_xml(warehouse, SAMPLE, source="archive", as_of=datetime(2026, 1, 1), schema=raw_schema)

    assert last_as_of(warehouse, ["annee", "archive"], raw_schema) == datetime(2026, 1, 1)
