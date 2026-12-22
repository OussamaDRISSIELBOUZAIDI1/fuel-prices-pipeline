"""Command line entry point, used by hand and by Airflow.

fuel-ingest instantane                 # latest prices (every 10 min)
fuel-ingest annee --since-days 3       # every change of the last 3 days (daily reconciliation)
fuel-ingest archive --year 2025        # a full past year (backfill)
"""

import argparse
import logging
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg

from fuel_ingestion.config import Settings, load_settings
from fuel_ingestion.download import (
    FIRST_ARCHIVE_YEAR,
    Source,
    as_of_for,
    download,
    extract_xml,
    landing_dir_for,
    purge_landing,
    source_url,
)
from fuel_ingestion.load import LoadResult, create_raw_schema, load_xml

log = logging.getLogger("fuel_ingestion")

PARIS = ZoneInfo("Europe/Paris")


def run(
    source: Source,
    settings: Settings,
    *,
    year: int | None = None,
    since_days: int | None = None,
    now: datetime | None = None,
) -> LoadResult:
    """Download one file, load it into the raw schema in a single transaction, then purge old files."""
    now = now or datetime.now(PARIS).replace(tzinfo=None)  # French local time, like the data
    since = None
    if since_days is not None:
        since = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=since_days)

    landing_dir = landing_dir_for(settings.data_dir, source, year)
    zip_path = download(source_url(source, year), landing_dir, now, settings.http_timeout_seconds)

    # The XML (up to ~400 MB) only lives for the duration of the load; the small ZIP is kept.
    with tempfile.TemporaryDirectory() as tmp:
        xml_path = extract_xml(zip_path, Path(tmp))
        # Leaving the `with` block commits on success and rolls back on any error.
        with psycopg.connect(**settings.connection_kwargs()) as conn:
            create_raw_schema(conn)
            result = load_xml(
                conn,
                xml_path,
                source=source.value,
                as_of=as_of_for(source, now, year),
                since=since,
                file_name=zip_path.name,
            )

    purge_landing(landing_dir, settings.landing_retention_days)
    return result


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="fuel-ingest", description="Load French fuel prices into the warehouse."
    )
    sub = parser.add_subparsers(dest="source", required=True)
    sub.add_parser(Source.INSTANTANE.value, help="latest price of each station")
    annee = sub.add_parser(Source.ANNEE.value, help="every declaration of the current year")
    annee.add_argument("--since-days", type=int, help="only load the last N days")
    archive = sub.add_parser(Source.ARCHIVE.value, help="every declaration of a past year")
    archive.add_argument("--year", type=int, required=True, help=f"year from {FIRST_ARCHIVE_YEAR}")
    args = parser.parse_args(argv)

    current_year = datetime.now(PARIS).year
    if args.source == Source.ARCHIVE and not FIRST_ARCHIVE_YEAR <= args.year < current_year:
        parser.error(f"--year must be between {FIRST_ARCHIVE_YEAR} and {current_year - 1}")
    return args


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = _parse_args(argv)
    result = run(
        Source(args.source),
        load_settings(),
        year=getattr(args, "year", None),
        since_days=getattr(args, "since_days", None),
    )
    log.info(
        "Load %d done: %d declarations read, %d new, %d stations",
        result.load_id,
        result.declarations_read,
        result.declarations_inserted,
        result.stations_read,
    )


if __name__ == "__main__":
    main()
