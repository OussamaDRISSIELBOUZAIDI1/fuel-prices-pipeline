"""Load parsed fuel price files into the raw schema of the warehouse.

Rows are streamed with COPY into temporary tables, then merged into the raw tables
with a single INSERT ... ON CONFLICT, which keeps loads fast and idempotent.

These functions never commit: the caller owns the transaction, so a load is
all-or-nothing and tests can roll everything back.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from importlib import resources
from pathlib import Path

import psycopg
from psycopg import sql

from fuel_ingestion.parse import Station, iter_stations

DEFAULT_SCHEMA = "raw"


@dataclass(frozen=True, slots=True)
class LoadResult:
    load_id: int
    declarations_read: int
    declarations_inserted: int
    stations_read: int


def _query(text: str, schema: str) -> sql.Composed:
    """Fill the {schema} placeholder safely (quoted as an identifier, never pasted as text)."""
    return sql.SQL(text).format(schema=sql.Identifier(schema))


def create_raw_schema(conn: psycopg.Connection, schema: str = DEFAULT_SCHEMA) -> None:
    """Create the raw schema and its tables if they do not exist yet."""
    ddl = resources.files("fuel_ingestion").joinpath("sql/raw_schema.sql").read_text(encoding="utf-8")
    conn.execute(_query(ddl, schema))


def last_as_of(
    conn: psycopg.Connection, sources: str | Sequence[str], schema: str = DEFAULT_SCHEMA
) -> datetime | None:
    """Freshness of the most recent successful load of the given source(s), or None if never loaded.

    Failed loads are rolled back, so they never appear in load_log and cannot move this mark.
    """
    names = [sources] if isinstance(sources, str) else list(sources)
    row = conn.execute(
        _query("select max(as_of) from {schema}.load_log where source = any(%s)", schema), (names,)
    ).fetchone()
    return row[0]


def load_xml(
    conn: psycopg.Connection,
    xml_path: Path,
    *,
    source: str,
    as_of: datetime,
    since: datetime | None = None,
    file_name: str | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> LoadResult:
    """Load one XML file into the raw tables and record the run in load_log.

    `as_of` is the point in time the file describes; it stops an old archive from
    overwriting a newer station description. `since` skips older declarations.
    `file_name` is recorded in load_log (defaults to the XML file name).
    """
    with conn.cursor() as cur:
        cur.execute(
            _query(
                "insert into {schema}.load_log (source, file_name, as_of) values (%s, %s, %s) "
                "returning load_id",
                schema,
            ),
            (source, file_name or xml_path.name, as_of),
        )
        load_id = cur.fetchone()[0]

        cur.execute("drop table if exists tmp_price_declarations, tmp_stations")
        cur.execute(
            """
            create temp table tmp_price_declarations (
                station_id bigint, fuel_id smallint, fuel_name text,
                price numeric(6, 3), declared_at timestamp
            ) on commit drop
            """
        )
        cur.execute(
            """
            create temp table tmp_stations (
                station_id bigint, postal_code text, city text, address text,
                latitude double precision, longitude double precision, road_type text
            ) on commit drop
            """
        )

        # Declarations are streamed straight from the parser; only the ~15,000 stations stay in memory.
        stations: dict[int, Station] = {}
        declarations_read = 0
        with cur.copy(
            "copy tmp_price_declarations (station_id, fuel_id, fuel_name, price, declared_at) from stdin"
        ) as copy:
            for station, declarations in iter_stations(xml_path, since=since):
                stations[station.station_id] = station
                for d in declarations:
                    copy.write_row((d.station_id, d.fuel_id, d.fuel_name, d.price, d.declared_at))
                    declarations_read += 1

        with cur.copy(
            "copy tmp_stations (station_id, postal_code, city, address, latitude, longitude, road_type) "
            "from stdin"
        ) as copy:
            for s in stations.values():
                copy.write_row(
                    (s.station_id, s.postal_code, s.city, s.address, s.latitude, s.longitude, s.road_type)
                )

        cur.execute(
            _query(
                """
                insert into {schema}.price_declarations
                    (station_id, fuel_id, fuel_name, price, declared_at, load_id)
                select station_id, fuel_id, fuel_name, price, declared_at, %s
                from tmp_price_declarations
                on conflict (station_id, fuel_id, declared_at) do nothing
                """,
                schema,
            ),
            (load_id,),
        )
        declarations_inserted = cur.rowcount

        cur.execute(
            _query(
                """
                insert into {schema}.stations as s
                    (station_id, postal_code, city, address, latitude, longitude, road_type, as_of, load_id)
                select station_id, postal_code, city, address, latitude, longitude, road_type, %s, %s
                from tmp_stations
                on conflict (station_id) do update set
                    postal_code = excluded.postal_code,
                    city        = excluded.city,
                    address     = excluded.address,
                    latitude    = excluded.latitude,
                    longitude   = excluded.longitude,
                    road_type   = excluded.road_type,
                    as_of       = excluded.as_of,
                    load_id     = excluded.load_id
                where s.as_of <= excluded.as_of
                """,
                schema,
            ),
            (as_of, load_id),
        )

        result = LoadResult(load_id, declarations_read, declarations_inserted, len(stations))
        cur.execute(
            _query(
                """
                update {schema}.load_log
                set declarations_read = %s, declarations_inserted = %s, stations_read = %s,
                    finished_at = clock_timestamp()
                where load_id = %s
                """,
                schema,
            ),
            (result.declarations_read, result.declarations_inserted, result.stations_read, load_id),
        )
    return result
