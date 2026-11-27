"""Poll Open-Meteo current conditions at the same stations IRIS watches."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from gabi_fetchers.config import Settings
from gabi_fetchers.publish import Publisher
from gabi_fetchers.stations import Station

log = logging.getLogger("gabi.weather")

FORECAST = "https://api.open-meteo.com/v1/forecast"
CURRENT = ",".join(
    [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "snowfall",
        "weather_code",
        "cloud_cover",
        "wind_speed_10m",
        "wind_direction_10m",
        "wind_gusts_10m",
        "visibility",
    ]
)


def observations_from_payload(payload: dict | list, stations: list[Station], *, fetched_at: datetime) -> list[dict]:
    blocks = payload if isinstance(payload, list) else [payload]
    if len(blocks) != len(stations):
        raise ValueError(f"Open-Meteo returned {len(blocks)} locations for {len(stations)} stations")
    rows = []
    fetched = fetched_at.isoformat(timespec="seconds")
    for station, block in zip(stations, blocks, strict=True):
        current = block.get("current") or {}
        rows.append(
            {
                "source": "open-meteo",
                "fetched_at": fetched,
                "station_eva": station.eva,
                "station_name": station.name,
                "role": station.role,
                "latitude": station.latitude,
                "longitude": station.longitude,
                "observation_time": current.get("time"),
                "temperature_c": current.get("temperature_2m"),
                "relative_humidity_pct": current.get("relative_humidity_2m"),
                "precipitation_mm": current.get("precipitation"),
                "rain_mm": current.get("rain"),
                "snowfall_cm": current.get("snowfall"),
                "weather_code": current.get("weather_code"),
                "cloud_cover_pct": current.get("cloud_cover"),
                "wind_speed_kmh": current.get("wind_speed_10m"),
                "wind_direction_deg": current.get("wind_direction_10m"),
                "wind_gusts_kmh": current.get("wind_gusts_10m"),
                "visibility_m": current.get("visibility"),
            }
        )
    return rows


class WeatherPoller:
    def __init__(self, settings: Settings, stations: list[Station], publisher: Publisher) -> None:
        self.settings = settings
        self.stations = stations
        self.publisher = publisher
        self._session = requests.Session()
        self._session.headers["User-Agent"] = "gabi-fetchers/0.1 (HAW DAD)"
        self._last: dict[str, str] = {}

    def fetch(self) -> list[dict]:
        params = {
            "latitude": ",".join(str(station.latitude) for station in self.stations),
            "longitude": ",".join(str(station.longitude) for station in self.stations),
            "current": CURRENT,
            "wind_speed_unit": "kmh",
            "timezone": "Europe/Berlin",
        }
        response = self._session.get(FORECAST, params=params, timeout=30)
        response.raise_for_status()
        now = datetime.now(ZoneInfo("Europe/Berlin"))
        return observations_from_payload(response.json(), self.stations, fetched_at=now)

    def publish(self, rows: list[dict]) -> int:
        sent = 0
        for row in rows:
            key = row["station_eva"]
            stable = {field: value for field, value in row.items() if field != "fetched_at"}
            digest = hashlib.sha256(json.dumps(stable, sort_keys=True).encode()).hexdigest()
            if self._last.get(key) == digest:
                continue
            self.publisher.publish(self.settings.topic_weather, key, row)
            self._last[key] = digest
            sent += 1
        self.publisher.flush()
        return sent

    def cycle(self) -> None:
        rows = self.fetch()
        sent = self.publish(rows)
        log.info("weather locations=%s published=%s", len(rows), sent)

    def run(self, *, once: bool) -> None:
        self.cycle()
        if once:
            return
        while True:
            time.sleep(self.settings.weather_poll_seconds)
            self.cycle()
