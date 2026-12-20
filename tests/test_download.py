import io
import os
import time
import zipfile
from datetime import datetime
from pathlib import Path

import pytest

from fuel_ingestion import download as dl
from fuel_ingestion.download import Source

NOW = datetime(2026, 12, 20, 14, 30, 5)
SAMPLE = Path(__file__).parent / "fixtures" / "sample_prices.xml"


def _zip_bytes(**files: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class FakeResponse:
    def __init__(self, body: bytes, status: int = 200):
        self.body, self.status = body, status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status >= 400:
            raise dl.requests.HTTPError(f"{self.status} error")

    def iter_content(self, chunk_size):
        yield self.body


@pytest.fixture
def fake_server(monkeypatch):
    """Replace the network: `fake_server.response` is what every GET returns."""

    class FakeSession:
        response = FakeResponse(b"")

        def get(self, url, **kwargs):
            return FakeSession.response

    monkeypatch.setattr(dl, "_session", FakeSession)
    return FakeSession


@pytest.mark.parametrize(
    ("source", "year", "url"),
    [
        (Source.INSTANTANE, None, "https://donnees.roulez-eco.fr/opendata/instantane"),
        (Source.ANNEE, None, "https://donnees.roulez-eco.fr/opendata/annee"),
        (Source.ARCHIVE, 2025, "https://donnees.roulez-eco.fr/opendata/annee/2025"),
    ],
)
def test_source_url(source, year, url):
    assert dl.source_url(source, year) == url


def test_archive_needs_a_year():
    with pytest.raises(ValueError, match="year"):
        dl.source_url(Source.ARCHIVE)


@pytest.mark.parametrize(
    ("source", "year", "expected"),
    [
        (Source.INSTANTANE, None, NOW),
        (Source.ANNEE, None, datetime(2026, 12, 20)),  # complete up to yesterday
        (Source.ARCHIVE, 2025, datetime(2026, 1, 1)),
    ],
)
def test_as_of_for(source, year, expected):
    assert dl.as_of_for(source, NOW, year) == expected


def test_landing_dir_for(tmp_path):
    assert dl.landing_dir_for(tmp_path, Source.ARCHIVE, 2025) == tmp_path / "landing" / "archive_2025"
    assert dl.landing_dir_for(tmp_path, Source.INSTANTANE) == tmp_path / "landing" / "instantane"


def test_download_saves_a_timestamped_zip(tmp_path, fake_server):
    fake_server.response = FakeResponse(_zip_bytes(**{"prix.xml": b"<pdv_liste/>"}))

    path = dl.download("https://example.test/instantane", tmp_path, NOW)

    assert path == tmp_path / "20261220T143005.zip"
    assert zipfile.is_zipfile(path)
    assert [p.name for p in tmp_path.iterdir()] == ["20261220T143005.zip"]  # no .part left


def test_download_rejects_a_page_that_is_not_a_zip(tmp_path, fake_server):
    fake_server.response = FakeResponse(b"<html>Page non trouvee</html>")

    with pytest.raises(ValueError, match="ZIP"):
        dl.download("https://example.test/instantane", tmp_path, NOW)
    assert list(tmp_path.iterdir()) == []


def test_download_raises_on_http_errors(tmp_path, fake_server):
    fake_server.response = FakeResponse(b"", status=404)

    with pytest.raises(dl.requests.HTTPError):
        dl.download("https://example.test/annee/1990", tmp_path, NOW)
    assert list(tmp_path.iterdir()) == []


def test_extract_xml(tmp_path):
    zip_path = tmp_path / "data.zip"
    zip_path.write_bytes(_zip_bytes(**{"PrixCarburants_instantane.xml": SAMPLE.read_bytes()}))

    xml_path = dl.extract_xml(zip_path, tmp_path / "out")

    assert xml_path.read_bytes() == SAMPLE.read_bytes()


@pytest.mark.parametrize("files", [{}, {"a.xml": b"<a/>", "b.xml": b"<b/>"}])
def test_extract_xml_expects_exactly_one_xml(tmp_path, files):
    zip_path = tmp_path / "data.zip"
    zip_path.write_bytes(_zip_bytes(**files))

    with pytest.raises(ValueError, match="exactly one XML"):
        dl.extract_xml(zip_path, tmp_path / "out")


def test_purge_landing_deletes_only_old_zips(tmp_path):
    now = time.time()
    old, recent = tmp_path / "old.zip", tmp_path / "recent.zip"
    for path, age_days in ((old, 8), (recent, 6)):
        path.write_bytes(b"zip")
        os.utime(path, (now - age_days * 86_400,) * 2)

    deleted = dl.purge_landing(tmp_path, retention_days=7, now=now)

    assert deleted == [old]
    assert [p.name for p in tmp_path.iterdir()] == ["recent.zip"]


def test_purge_landing_ignores_a_missing_folder(tmp_path):
    assert dl.purge_landing(tmp_path / "missing", retention_days=7) == []
