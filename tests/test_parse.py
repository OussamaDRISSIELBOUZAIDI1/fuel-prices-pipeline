from datetime import datetime
from pathlib import Path

import pytest

from fuel_ingestion.parse import (
    PriceDeclaration,
    Station,
    iter_stations,
    parse_coordinate,
    parse_price,
    parse_timestamp,
)

SAMPLE = Path(__file__).parent / "fixtures" / "sample_prices.xml"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-12-18T10:08:17", datetime(2026, 12, 18, 10, 8, 17)),  # yearly files
        ("2026-12-18 10:08:17", datetime(2026, 12, 18, 10, 8, 17)),  # live feed
        ("2007-01-04 18:43:38.841521", datetime(2007, 1, 4, 18, 43, 38)),  # legacy archives
        (" 2026-12-18T10:08:17 ", datetime(2026, 12, 18, 10, 8, 17)),  # stray whitespace
    ],
)
def test_parse_timestamp_accepts_all_published_formats(raw, expected):
    assert parse_timestamp(raw) == expected


@pytest.mark.parametrize(("raw", "expected"), [("4622100", 46.221), ("-49100", -0.491)])
def test_parse_coordinate_divides_by_100_000(raw, expected):
    assert parse_coordinate(raw) == pytest.approx(expected)


@pytest.mark.parametrize("raw", ["", None, "n/a"])
def test_parse_coordinate_returns_none_when_missing_or_invalid(raw):
    assert parse_coordinate(raw) is None


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("1.866", 1.866), ("0.869", 0.869), ("999", 0.999), ("1459", 1.459)],
)
def test_parse_price_converts_legacy_thousandths(raw, expected):
    assert parse_price(raw) == pytest.approx(expected)


@pytest.fixture(scope="module")
def parsed() -> dict[int, tuple[Station, list[PriceDeclaration]]]:
    return {station.station_id: (station, prices) for station, prices in iter_stations(SAMPLE)}


def test_reads_every_station(parsed):
    assert set(parsed) == {1000007, 49480005, 75015001, 20000001}


def test_decodes_iso_8859_1_accents(parsed):
    station, _ = parsed[1000007]
    assert station.city == "Saint-Denis-lès-Bourg"


def test_maps_station_attributes(parsed):
    station, _ = parsed[49480005]
    assert station == Station(
        station_id=49480005,
        postal_code="49480",
        city="Saint-Sylvain-d'Anjou",
        address="A11 Aire des portes d'Angers",
        latitude=pytest.approx(47.5),
        longitude=pytest.approx(-0.491),
        road_type="A",
    )


def test_keeps_every_declaration_including_same_price_redeclarations(parsed):
    _, prices = parsed[1000007]
    gazole = [p for p in prices if p.fuel_name == "Gazole"]
    assert [(p.declared_at.day, p.declared_at.hour, p.price) for p in gazole] == [
        (15, 9, 1.876),
        (16, 1, 1.876),
        (16, 9, 1.866),
    ]


def test_reads_legacy_archive_format(parsed):
    _, prices = parsed[75015001]
    assert prices == [
        PriceDeclaration(
            station_id=75015001,
            fuel_id=1,
            fuel_name="Gazole",
            price=pytest.approx(0.999),
            declared_at=datetime(2007, 1, 4, 18, 43, 38),
        )
    ]


def test_tolerates_incomplete_station(parsed):
    station, prices = parsed[20000001]
    assert (station.city, station.latitude, station.longitude) == (None, None, None)
    assert prices == []  # the empty <prix/> element is skipped


def test_ignores_stock_outs_which_are_not_prices(parsed):
    _, prices = parsed[1000007]
    assert {p.fuel_name for p in prices} == {"Gazole", "E10"}


def test_since_filters_out_older_declarations():
    since = datetime(2026, 12, 16, 9, 0)
    declarations = [p for _, prices in iter_stations(SAMPLE, since=since) for p in prices]
    assert all(p.declared_at >= since for p in declarations)
    assert len(declarations) == 3  # Gazole 09:36, E10 09:36, SP98 22:14
