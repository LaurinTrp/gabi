"""Poll DB OpenBoards (arrivals/departures) for Hamburg stations → Kafka iris.stops."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import requests

from gabi_fetchers.config import Settings
from gabi_fetchers.publish import Publisher
from gabi_fetchers.stations import Station

log = logging.getLogger("gabi.openboards")

BERLIN = ZoneInfo("Europe/Berlin")
BASE = "https://apis.deutschebahn.com/db-api-marketplace/apis/open-boards/v1"
MAX_ENTRIES = 50  # API-enforced ceiling


def _dig(obj: Any, *path: str) -> Any:
    cur = obj
    for key in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return cur


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=BERLIN)
    return parsed.astimezone(BERLIN)


def _format_dt(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.isoformat(timespec="minutes")


def _delay_min(planned: datetime | None, realtime: datetime | None, cancelled: bool) -> int | None:
    if cancelled or planned is None or realtime is None:
        return None
    return int((realtime - planned).total_seconds() // 60)


def _stop_eva(entry: dict) -> str | None:
    for path in (
        ("stopPlace", "evaNumber"),
        ("station", "evaNumber"),
        ("stop", "evaNumber"),
        ("evaNumber",),
    ):
        value = _dig(entry, *path) if len(path) > 1 else entry.get(path[0])
        text = _as_str(value)
        if text:
            return text
    return None


def _platform_name(value: Any) -> str | None:
    if isinstance(value, dict):
        return _as_str(value.get("name") or value.get("label"))
    return _as_str(value)


def _transport_bits(entry: dict) -> tuple[str | None, str | None, str | None]:
    transport = entry.get("transport") if isinstance(entry.get("transport"), dict) else {}
    line_obj = transport.get("line") if isinstance(transport.get("line"), dict) else {}
    line = _as_str(line_obj.get("name") or transport.get("journeyDescription") or transport.get("name"))
    category = _as_str(transport.get("type") or line_obj.get("productName") or transport.get("category"))
    number = _as_str(
        transport.get("journeyNumber")
        or transport.get("number")
        or line_obj.get("number")
        or transport.get("journeyID")
    )
    return category, number, line


def _endpoint_name(entry: dict, *, event: str) -> str | None:
    journey = entry.get("journeyInfo") if isinstance(entry.get("journeyInfo"), dict) else {}
    key = "destination" if event == "departure" else "origin"
    node = journey.get(key) if isinstance(journey.get(key), dict) else {}
    return _as_str(node.get("name") or node.get("label") or node.get("evaNumber"))


def _cancelled(entry: dict, planned: datetime | None, realtime: datetime | None) -> bool:
    for key in ("canceled", "cancelled", "isCanceled", "isCancelled"):
        if entry.get(key) is True:
            return True
    status = _as_str(entry.get("status") or entry.get("stopStatus") or entry.get("timetableStatus"))
    if status and status.upper() in {"CANCELED", "CANCELLED", "AUSFALL"}:
        return True
    # Best effort when API omits realtime for a scheduled stop (same heuristic as public MCP client).
    if planned is not None and realtime is None and entry.get("time") is None:
        messages = entry.get("messages")
        if isinstance(messages, list) and messages:
            blob = json.dumps(messages, ensure_ascii=False).lower()
            if "ausfall" in blob or "cancel" in blob:
                return True
    return False


def _stop_id(entry: dict, *, station_eva: str, event: str, planned: datetime | None, line: str | None) -> str:
    for path in (
        ("journeyId",),
        ("journeyID",),
        ("id",),
        ("transport", "journeyID"),
        ("transport", "journeyId"),
        ("transport", "id"),
    ):
        value = _dig(entry, *path) if len(path) > 1 else entry.get(path[0])
        text = _as_str(value)
        if text:
            return f"{text}:{event}"
    stamp = planned.isoformat(timespec="minutes") if planned else "na"
    return f"{station_eva}:{event}:{stamp}:{line or 'na'}"


def record_from_entry(
    entry: dict,
    *,
    event: str,
    station: Station,
    fetched_at: datetime,
) -> dict | None:
    planned = _parse_dt(_as_str(entry.get("timeSchedule") or entry.get("scheduledTime")))
    realtime = _parse_dt(_as_str(entry.get("time") or entry.get("realtimeTime") or entry.get("estimatedTime")))
    cancelled = _cancelled(entry, planned, realtime)
    if planned is None and realtime is None and not cancelled:
        return None

    category, number, line = _transport_bits(entry)
    if not line and category and number:
        line = f"{category} {number}"

    messages = entry.get("messages") if isinstance(entry.get("messages"), list) else []
    stop_id = _stop_id(entry, station_eva=station.eva, event=event, planned=planned, line=line)

    return {
        "source": "open-boards",
        "fetched_at": fetched_at.isoformat(timespec="seconds"),
        "station_eva": station.eva,
        "station_name": station.name,
        "role": station.role,
        "latitude": station.latitude,
        "longitude": station.longitude,
        "stop_id": stop_id,
        "category": category,
        "number": number,
        "line": line,
        "event": event,
        "planned_time": _format_dt(planned),
        "changed_time": _format_dt(realtime),
        "delay_min": _delay_min(planned, realtime, cancelled),
        "planned_platform": _platform_name(entry.get("platformSchedule")),
        "changed_platform": _platform_name(entry.get("platform")),
        "status": "cancelled" if cancelled else ("realtime" if realtime else "planned"),
        "cancelled": cancelled,
        "hidden": False,
        "origin": _endpoint_name(entry, event="arrival") if event == "arrival" else None,
        "destination": _endpoint_name(entry, event="departure") if event == "departure" else None,
        "messages": messages,
    }


def records_from_payload(
    payload: dict,
    *,
    event: str,
    stations_by_eva: dict[str, Station],
    fetched_at: datetime,
    fallback_station: Station | None = None,
) -> list[dict]:
    key = "departures" if event == "departure" else "arrivals"
    entries = payload.get(key)
    if not isinstance(entries, list):
        # Some responses nest under boards / data.
        for alt in ("boards", "data", "items"):
            nested = payload.get(alt)
            if isinstance(nested, list):
                entries = nested
                break
        else:
            entries = []

    rows: list[dict] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        eva = _stop_eva(entry) or (fallback_station.eva if fallback_station else None)
        station = stations_by_eva.get(eva) if eva else None
        if station is None:
            station = fallback_station
        if station is None:
            continue
        row = record_from_entry(entry, event=event, station=station, fetched_at=fetched_at)
        if row:
            rows.append(row)
    return rows


class OpenBoardsClient:
    def __init__(self, client_id: str, api_key: str) -> None:
        self._session = requests.Session()
        self._session.headers.update(
            {
                "DB-Client-Id": client_id,
                "DB-Api-Key": api_key,
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "gabi-fetchers/0.2 (HAW DAD OpenBoards)",
            }
        )

    def board(
        self,
        endpoint: str,
        *,
        eva_numbers: list[str],
        time_start: datetime,
        time_end: datetime,
    ) -> dict:
        body = {
            "stopPlaceOrStation": {"evaNumbers": eva_numbers},
            "timeWindow": {
                "timeStart": time_start.isoformat(timespec="seconds"),
                "timeEnd": time_end.isoformat(timespec="seconds"),
            },
            "maxEntriesPerTransportType": MAX_ENTRIES,
            "maxViaStops": 0,
            "languages": ["deu"],
        }
        url = f"{BASE}/{endpoint.lstrip('/')}"
        response = self._session.post(url, json=body, timeout=45)
        if response.status_code == 429:
            log.warning("OpenBoards rate limit on %s, backing off 60s", endpoint)
            time.sleep(60)
            response = self._session.post(url, json=body, timeout=45)
        if response.status_code >= 400:
            detail = " ".join(response.text.split())[:400]
            raise requests.HTTPError(f"{response.status_code} {detail}", response=response)
        return response.json()


def _fingerprint(record: dict) -> str:
    stable = {key: value for key, value in record.items() if key != "fetched_at"}
    raw = json.dumps(stable, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


class OpenBoardsPoller:
    """Fetch arrival/departure boards and publish the same iris.stops schema Spark expects."""

    def __init__(
        self,
        settings: Settings,
        stations: list[Station],
        publisher: Publisher,
        client: OpenBoardsClient,
    ) -> None:
        self.settings = settings
        self.stations = stations
        self.publisher = publisher
        self.client = client
        self._published: dict[str, str] = {}
        self.stations_by_eva = {station.eva: station for station in stations}

    def _window(self, now: datetime) -> tuple[datetime, datetime]:
        minutes = max(15, self.settings.openboards_window_minutes)
        return now - timedelta(minutes=5), now + timedelta(minutes=minutes)

    def _fetch_station_event(self, station: Station, event: str, start: datetime, end: datetime) -> list[dict]:
        endpoint = "departures" if event == "departure" else "arrivals"
        try:
            payload = self.client.board(
                endpoint,
                eva_numbers=[station.eva],
                time_start=start,
                time_end=end,
            )
        except (requests.RequestException, ValueError, json.JSONDecodeError) as exc:
            log.error("OpenBoards %s %s failed: %s", endpoint, station.eva, exc)
            return []
        return records_from_payload(
            payload,
            event=event,
            stations_by_eva=self.stations_by_eva,
            fetched_at=datetime.now(BERLIN),
            fallback_station=station,
        )

    def cycle(self) -> None:
        now = datetime.now(BERLIN)
        start, end = self._window(now)
        rows: list[dict] = []
        calls = 0
        for station in self.stations:
            for event in ("arrival", "departure"):
                rows.extend(self._fetch_station_event(station, event, start, end))
                calls += 1
                # Stay friendly to Marketplace rate limits.
                time.sleep(0.15)

        sent = 0
        for record in rows:
            key = f"{record['station_eva']}:{record['stop_id']}:{record['event']}"
            digest = _fingerprint(record)
            if self._published.get(key) == digest:
                continue
            self.publisher.publish(self.settings.topic_iris, key, record)
            self._published[key] = digest
            sent += 1
        self.publisher.flush()
        if len(self._published) > 20000:
            self._published.clear()
        log.info(
            "openboards calls=%s rows=%s published=%s window=%s..%s",
            calls,
            len(rows),
            sent,
            start.isoformat(timespec="minutes"),
            end.isoformat(timespec="minutes"),
        )

    def run(self, *, once: bool) -> None:
        self.cycle()
        if once:
            return
        while True:
            time.sleep(self.settings.iris_poll_seconds)
            self.cycle()


# Backwards-compatible names used by __main__ / compose command "iris".
IrisClient = OpenBoardsClient
IrisPoller = OpenBoardsPoller
