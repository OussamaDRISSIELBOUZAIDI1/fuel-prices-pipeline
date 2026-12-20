"""Download the official ZIP files into a local landing zone.

    data/landing/instantane/20261220T143000.zip
    data/landing/annee/20261220T061500.zip
    data/landing/archive_2025/20261220T090000.zip

ZIPs are kept for a few days so a load can be replayed without downloading again.
"""

import logging
import time
import zipfile
from datetime import datetime
from enum import StrEnum
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

BASE_URL = "https://donnees.roulez-eco.fr/opendata"
FIRST_ARCHIVE_YEAR = 2007


class Source(StrEnum):
    INSTANTANE = "instantane"  # latest price of each station, refreshed about every 10 minutes
    ANNEE = "annee"  # every declaration of the current year, up to yesterday
    ARCHIVE = "archive"  # every declaration of a past year


def source_url(source: Source, year: int | None = None) -> str:
    if source is Source.ARCHIVE:
        if year is None:
            raise ValueError("the archive source needs a year, e.g. year=2025")
        return f"{BASE_URL}/annee/{year}"
    return f"{BASE_URL}/{source.value}"


def as_of_for(source: Source, now: datetime, year: int | None = None) -> datetime:
    """Point in time described by a file (French local time, like the data itself)."""
    if source is Source.INSTANTANE:
        return now
    if source is Source.ANNEE:
        return now.replace(hour=0, minute=0, second=0, microsecond=0)  # complete up to yesterday
    if year is None:
        raise ValueError("the archive source needs a year")
    return datetime(year + 1, 1, 1)  # a closed year describes stations as of its last day


def landing_dir_for(data_dir: Path, source: Source, year: int | None = None) -> Path:
    name = f"archive_{year}" if source is Source.ARCHIVE else source.value
    return data_dir / "landing" / name


def _session() -> requests.Session:
    """HTTP session that retries temporary server errors with a growing pause (2 s, 4 s, 8 s)."""
    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def download(url: str, landing_dir: Path, now: datetime, timeout: int = 300) -> Path:
    """Download `url` to <landing_dir>/<timestamp>.zip and return its path.

    The file is written under a temporary name and renamed only once it is complete
    and valid, so a cut connection never leaves a half-written ZIP behind.
    """
    landing_dir.mkdir(parents=True, exist_ok=True)
    target = landing_dir / f"{now:%Y%m%dT%H%M%S}.zip"
    partial = target.with_name(target.name + ".part")

    log.info("Downloading %s", url)
    try:
        with _session().get(url, stream=True, timeout=timeout) as response:
            response.raise_for_status()
            with partial.open("wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
        if not zipfile.is_zipfile(partial):
            raise ValueError(f"{url} did not return a ZIP file")
        partial.replace(target)
    finally:
        partial.unlink(missing_ok=True)

    log.info("Saved %s (%.1f MB)", target, target.stat().st_size / 1e6)
    return target


def extract_xml(zip_path: Path, dest_dir: Path) -> Path:
    """Every official ZIP holds exactly one XML file."""
    with zipfile.ZipFile(zip_path) as archive:
        names = [n for n in archive.namelist() if n.lower().endswith(".xml")]
        if len(names) != 1:
            raise ValueError(f"{zip_path.name} should contain exactly one XML file, found {names}")
        return Path(archive.extract(names[0], dest_dir))


def purge_landing(landing_dir: Path, retention_days: int, now: float | None = None) -> list[Path]:
    """Delete landed ZIPs older than the retention period; return what was deleted."""
    if not landing_dir.exists():
        return []
    limit = (now or time.time()) - retention_days * 86_400
    deleted = [p for p in landing_dir.glob("*.zip") if p.stat().st_mtime < limit]
    for path in deleted:
        path.unlink()
    if deleted:
        log.info("Purged %d file(s) older than %d days from %s", len(deleted), retention_days, landing_dir)
    return deleted
