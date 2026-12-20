"""Streaming parser for the official fuel price XML files.

Each station is a <pdv> element:

    <pdv id="1000007" latitude="4622100" longitude="524500" cp="01000" pop="R">
      <adresse>AVENUE FRANCOIS PIGNIER</adresse>
      <ville>Bourg-en-Bresse</ville>
      <prix nom="Gazole" id="1" maj="2026-12-16T09:36:00" valeur="1.866"/>
    </pdv>

Yearly files reach ~400 MB, so stations are read one at a time and released
from memory (iterparse + clear) instead of loading the whole document.
The file encoding (ISO-8859-1) is declared in the XML header and handled by the parser.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from xml.etree import ElementTree

# Prices above this value can only be legacy values in thousandths of a euro (e.g. "999" = 0.999 €).
_LEGACY_PRICE_THRESHOLD = 100


@dataclass(frozen=True, slots=True)
class Station:
    station_id: int
    postal_code: str | None
    city: str | None
    address: str | None
    latitude: float | None
    longitude: float | None
    road_type: str | None  # "R" = road, "A" = motorway


@dataclass(frozen=True, slots=True)
class PriceDeclaration:
    station_id: int
    fuel_id: int
    fuel_name: str
    price: float  # euros per litre
    declared_at: datetime  # French local time (Europe/Paris), as published


def parse_timestamp(value: str) -> datetime:
    """Parse the timestamp formats found across feeds and years.

    "2026-12-18 10:08:17" (live feed), "2026-12-18T10:08:17" (yearly files),
    "2007-01-04 18:43:38.841521" (legacy archives, fractional seconds dropped).
    """
    return datetime.strptime(value.strip().replace("T", " ")[:19], "%Y-%m-%d %H:%M:%S")


def parse_coordinate(value: str | None) -> float | None:
    """Coordinates are published multiplied by 100,000 (4622100 -> 46.221)."""
    if not value:
        return None
    try:
        return float(value) / 100_000
    except ValueError:
        return None


def parse_price(value: str) -> float:
    """Return the price in euros; legacy archives publish thousandths of a euro."""
    price = float(value)
    return price / 1000 if price > _LEGACY_PRICE_THRESHOLD else price


def _child_text(element: ElementTree.Element, tag: str) -> str | None:
    child = element.find(tag)
    if child is None or child.text is None:
        return None
    return child.text.strip() or None


def _parse_station(element: ElementTree.Element) -> Station:
    return Station(
        station_id=int(element.get("id")),
        postal_code=element.get("cp") or None,
        city=_child_text(element, "ville"),
        address=_child_text(element, "adresse"),
        latitude=parse_coordinate(element.get("latitude")),
        longitude=parse_coordinate(element.get("longitude")),
        road_type=element.get("pop") or None,
    )


def _parse_prices(
    element: ElementTree.Element, station_id: int, since: datetime | None
) -> list[PriceDeclaration]:
    prices = []
    for price in element.iterfind("prix"):
        fuel_id, fuel_name = price.get("id"), price.get("nom")
        value, declared = price.get("valeur"), price.get("maj")
        # Some stations publish an empty <prix/> element: it carries no information.
        if not (fuel_id and fuel_name and value and declared):
            continue
        declared_at = parse_timestamp(declared)
        if since is not None and declared_at < since:
            continue
        prices.append(
            PriceDeclaration(
                station_id=station_id,
                fuel_id=int(fuel_id),
                fuel_name=fuel_name,
                price=parse_price(value),
                declared_at=declared_at,
            )
        )
    return prices


def iter_stations(
    xml_path: Path, since: datetime | None = None
) -> Iterator[tuple[Station, list[PriceDeclaration]]]:
    """Yield each station with its price declarations, reading the file as a stream.

    `since` skips declarations older than the given timestamp (used for daily reconciliation).
    """
    for _, element in ElementTree.iterparse(xml_path, events=("end",)):
        if element.tag != "pdv":
            continue
        station = _parse_station(element)
        yield station, _parse_prices(element, station.station_id, since)
        element.clear()
