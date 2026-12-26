from datetime import datetime

import pytest

from fuel_ingestion.cli import MissingArchiveError, _parse_args, resume_since

NOW = datetime(2026, 12, 22, 6, 15)


def test_never_loaded_means_the_whole_year():
    assert resume_since(None, NOW) is None


def test_resumes_one_day_before_the_last_load():
    assert resume_since(datetime(2026, 12, 21), NOW) == datetime(2026, 12, 20)


def test_the_window_grows_with_the_gap():
    # Machine switched off for 10 days: the 10 days are reloaded, not just the last 3.
    assert resume_since(datetime(2026, 12, 12), NOW) == datetime(2026, 12, 11)


def test_a_gap_crossing_new_year_stops_and_asks_for_the_archive():
    # Machine off from 28/12 to 03/01: the end of December is only in the 2025 archive.
    with pytest.raises(MissingArchiveError, match="archive --year 2025"):
        resume_since(datetime(2025, 12, 28), datetime(2026, 1, 3, 6, 15))


def test_new_year_day_stops_even_without_an_outage():
    # The yearly file of 31/12 stops at 30/12: 31 December only exists in the archive.
    with pytest.raises(MissingArchiveError):
        resume_since(datetime(2025, 12, 31), datetime(2026, 1, 1, 6, 15))


def test_a_loaded_archive_clears_the_new_year_gap():
    # Archive 2025 loaded: as_of = 01/01/2026, so the whole current year is loaded, never before it.
    assert resume_since(datetime(2026, 1, 1), datetime(2026, 1, 5, 6, 15)) == datetime(2026, 1, 1)


def test_resume_and_since_days_cannot_be_combined():
    with pytest.raises(SystemExit):
        _parse_args(["annee", "--resume", "--since-days", "3"])


def test_resume_option_is_parsed():
    assert _parse_args(["annee", "--resume"]).resume is True
