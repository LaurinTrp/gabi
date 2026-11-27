"""Hamburg-area stations only (city hubs + district S-/Regionalbahnhöfe).

EVA numbers and coordinates from the public DB station list
(7-digit form used by Timetables). No remote corridor edges
(Elmshorn, Büchen, Lüneburg, …).
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Station:
    eva: str
    name: str
    role: str
    latitude: float
    longitude: float


# Spatial coverage across Hamburg: core hubs + east/west/south districts.
DEFAULT_STATIONS: tuple[Station, ...] = (
    Station("8002549", "Hamburg Hbf", "hub", 53.552736, 10.006909),
    Station("8002548", "Hamburg Dammtor", "hub", 53.560751, 9.989566),
    Station("8002553", "Hamburg-Altona", "hub", 53.552695, 9.935175),
    Station("8000147", "Hamburg-Harburg", "hub", 53.455908, 9.991701),
    Station("8002550", "Hamburg Berliner Tor", "metro", 53.55258, 10.02466),
    Station("8002554", "Hamburg-Bergedorf", "metro", 53.489832, 10.206171),
    Station("8002557", "Hamburg-Neugraben", "metro", 53.474143, 9.852048),
    Station("8002628", "Hamburg-Hasselbrook", "metro", 53.564711, 10.056129),
    Station("8002555", "Hamburg-Ohlsdorf", "metro", 53.62047, 10.03235),
    Station("8004267", "Harburg Rathaus", "metro", 53.460694, 9.980463),
)


def load_stations() -> list[Station]:
    raw = os.environ.get("STATIONS", "").strip()
    if not raw:
        return list(DEFAULT_STATIONS)
    wanted = [part.strip() for part in raw.split(",") if part.strip()]
    by_eva = {station.eva: station for station in DEFAULT_STATIONS}
    missing = [eva for eva in wanted if eva not in by_eva]
    if missing:
        known = ", ".join(station.eva for station in DEFAULT_STATIONS)
        raise SystemExit(f"Unknown EVA in STATIONS: {', '.join(missing)}. Known: {known}")
    return [by_eva[eva] for eva in wanted]
