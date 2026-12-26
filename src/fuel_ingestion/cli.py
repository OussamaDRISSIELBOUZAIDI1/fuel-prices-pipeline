"""Command line entry point, used by hand and by Airflow.

fuel-ingest instantane                 # latest prices (every 10 min)
fuel-ingest annee --resume             # every change since the last yearly load (daily reconciliation)
fuel-ingest annee --since-days 3       # every change of the last 3 days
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
from fuel_ingestion.load import LoadResult, create_raw_schema, last_as_of, load_xml

log = logging.getLogger("fuel_ingestion")

PARIS = ZoneInfo("Europe/Paris")
RESUME_MARGIN = timedelta(days=1)


class MissingArchiveError(RuntimeError):
    """The end of last year is missing and only the archive file can provide it."""


def resume_since(last: datetime | None, now: datetime) -> datetime | None:
    """Where the daily reconciliation restarts: the last yearly load, minus a safety margin.

    Like a bookmark, the window grows with the gap, so a machine switched off for days
    catches up on its own. None means "load the whole yearly file".

    The yearly file only holds the current year. If the last load does not reach 1 January,
    the end of last year is missing: we stop loudly, before loading anything, so the bookmark
    does not move past the gap. Loading the archive of last year (as_of = 1 January) clears it.
    """
    if last is None:
        return None
    start_of_year = datetime(now.year, 1, 1)
    if last < start_of_year:
        raise MissingArchiveError(
            f"The last yearly load only covers up to {last:%Y-%m-%d}, but the yearly file now holds "
            f"{now.year} only. Load the end of {now.year - 1} first with "
            f"`fuel-ingest archive --year {now.year - 1}` (the archive is published around 5 January), "
            "then rerun this task."
        )
    since = last.replace(hour=0, minute=0, second=0, microsecond=0) - RESUME_MARGIN
    return max(since, start_of_year)


def run(
    source: Source,
    settings: Settings,
    *,
    year: int | None = None,
    since_days: int | None = None,
    resume: bool = False,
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
            if resume:
                # A loaded archive also counts: it covers its whole year (as_of = 1 January after).
                last = last_as_of(conn, [Source.ANNEE.value, Source.ARCHIVE.value])
                since = resume_since(last, now)
                log.info("Resuming from %s", since or "the start of the year")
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
    window = annee.add_mutually_exclusive_group()
    window.add_argument("--since-days", type=int, help="only load the last N days")
    window.add_argument("--resume", action="store_true", help="only load what came after the last load")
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
        resume=getattr(args, "resume", False),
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
