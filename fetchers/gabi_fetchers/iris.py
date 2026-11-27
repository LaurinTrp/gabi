"""Poll DB Timetables (IRIS) for the Hamburg station set and publish stop snapshots."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime, timedelta
from xml.etree import ElementTree

import requests

from gabi_fetchers.config import Settings
from gabi_fetchers.iris_xml import (
    BERLIN,
    StopState,
    parse_timetable,
    prune_stops,
    records_for_stop,
)
from gabi_fetchers.publish import Publisher
from gabi_fetchers.stations import Station

log = logging.getLogger("gabi.iris")

BASE = "https://apis.deutschebahn.com/db-api-marketplace/apis/timetables/v1"
PLAN_HOURS = 2


class IrisClient:
    def __init__(self, client_id: str, api_key: str) -> None:
        self._session = requests.Session()
        self._session.headers.update(
            {
                "DB-Client-Id": client_id,
                "DB-Api-Key": api_key,
                "Accept": "application/xml",
                "User-Agent": "gabi-fetchers/0.1 (HAW DAD)",
            }
        )

    def get(self, path: str) -> str:
        url = f"{BASE}/{path.lstrip('/')}"
        response = self._session.get(url, timeout=30)
        if response.status_code == 429:
            log.warning("IRIS rate limit on %s, backing off 60s", path)
            time.sleep(60)
            response = self._session.get(url, timeout=30)
        if response.status_code >= 400:
            detail = " ".join(response.text.split())[:300]
            raise requests.HTTPError(f"{response.status_code} {detail}", response=response)
        return response.text


def _plan_slots(now: datetime) -> list[tuple[str, str]]:
    slots = []
    for offset in range(PLAN_HOURS):
        moment = now + timedelta(hours=offset)
        slots.append((moment.strftime("%y%m%d"), moment.strftime("%H")))
    return slots


def _apply(board: dict[str, StopState], stops: list[StopState]) -> None:
    for stop in stops:
        current = board.get(stop.stop_id)
        if current is None:
            board[stop.stop_id] = stop
        else:
            current.merge(stop)


def _fingerprint(record: dict) -> str:
    stable = {key: value for key, value in record.items() if key != "fetched_at"}
    raw = json.dumps(stable, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(raw.encode()).hexdigest()


class IrisPoller:
    def __init__(self, settings: Settings, stations: list[Station], publisher: Publisher, client: IrisClient) -> None:
        self.settings = settings
        self.stations = stations
        self.publisher = publisher
        self.client = client
        self.board: dict[str, StopState] = {}
        self._published: dict[str, str] = {}
        self._last_plan: datetime | None = None

    def _fetch_xml(self, path: str, station: Station) -> list[StopState]:
        try:
            body = self.client.get(path)
        except (requests.RequestException, ElementTree.ParseError) as exc:
            log.error("IRIS %s failed: %s", path, exc)
            return []
        try:
            return parse_timetable(body, station_eva=station.eva, station_name=station.name)
        except ElementTree.ParseError as exc:
            log.error("IRIS %s is not XML: %s", path, exc)
            return []

    def refresh_plan(self, now: datetime) -> int:
        calls = 0
        for station in self.stations:
            for date_tag, hour in _plan_slots(now):
                stops = self._fetch_xml(f"plan/{station.eva}/{date_tag}/{hour}", station)
                _apply(self.board, stops)
                calls += 1
            changes = self._fetch_xml(f"fchg/{station.eva}", station)
            _apply(self.board, changes)
            calls += 1
        self._last_plan = now
        return calls

    def poll_changes(self) -> int:
        calls = 0
        for station in self.stations:
            changes = self._fetch_xml(f"rchg/{station.eva}", station)
            _apply(self.board, changes)
            calls += 1
        return calls

    def publish(self, now: datetime) -> int:
        by_eva = {station.eva: station for station in self.stations}
        sent = 0
        for stop in self.board.values():
            station = by_eva.get(stop.station_eva)
            if station is None:
                continue
            for record in records_for_stop(
                stop,
                fetched_at=now,
                latitude=station.latitude,
                longitude=station.longitude,
                role=station.role,
            ):
                key = f"{record['station_eva']}:{record['stop_id']}:{record['event']}"
                digest = _fingerprint(record)
                if self._published.get(key) == digest:
                    continue
                self.publisher.publish(self.settings.topic_iris, key, record)
                self._published[key] = digest
                sent += 1
        self.publisher.flush()
        return sent

    def cycle(self, *, force_plan: bool = False) -> None:
        now = datetime.now(BERLIN)
        refresh = force_plan or self._last_plan is None or (
            now - self._last_plan
        ).total_seconds() >= self.settings.iris_plan_refresh_seconds
        if refresh:
            calls = self.refresh_plan(now)
            kind = "plan+fchg"
        else:
            calls = self.poll_changes()
            kind = "rchg"
        prune_stops(self.board, now=now)
        sent = self.publish(now)
        log.info("%s calls=%s board=%s published=%s", kind, calls, len(self.board), sent)

    def run(self, *, once: bool) -> None:
        self.cycle(force_plan=True)
        if once:
            return
        while True:
            time.sleep(self.settings.iris_poll_seconds)
            self.cycle()
