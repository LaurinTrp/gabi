"""Parse and merge IRIS Timetables XML into stop snapshots."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

BERLIN = ZoneInfo("Europe/Berlin")

STATUS = {"a": "added", "c": "cancelled", "p": "planned"}


def local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def parse_iris_time(value: str | None) -> datetime | None:
    if not value or len(value) != 10 or not value.isdigit():
        return None
    year = 2000 + int(value[0:2])
    return datetime(
        year,
        int(value[2:4]),
        int(value[4:6]),
        int(value[6:8]),
        int(value[8:10]),
        tzinfo=BERLIN,
    )


def format_dt(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.isoformat(timespec="minutes")


@dataclass
class EventState:
    attrs: dict[str, str] = field(default_factory=dict)

    def merge(self, attrs: dict[str, str]) -> None:
        self.attrs.update({key: value for key, value in attrs.items() if value is not None})

    @property
    def planned(self) -> datetime | None:
        return parse_iris_time(self.attrs.get("pt"))

    @property
    def changed(self) -> datetime | None:
        return parse_iris_time(self.attrs.get("ct"))

    @property
    def status(self) -> str | None:
        code = self.attrs.get("cs") or self.attrs.get("ps")
        if not code:
            return None
        return STATUS.get(code, code)

    @property
    def cancelled(self) -> bool:
        return self.attrs.get("cs") == "c"


@dataclass
class StopState:
    stop_id: str
    station_eva: str
    station_name: str
    trip: dict[str, str] = field(default_factory=dict)
    arrival: EventState | None = None
    departure: EventState | None = None
    messages: list[dict[str, str]] = field(default_factory=list)

    def merge(self, other: StopState) -> None:
        if other.trip:
            self.trip.update(other.trip)
        if other.arrival is not None:
            if self.arrival is None:
                self.arrival = EventState()
            self.arrival.merge(other.arrival.attrs)
        if other.departure is not None:
            if self.departure is None:
                self.departure = EventState()
            self.departure.merge(other.departure.attrs)
        if other.messages:
            by_id = {msg.get("id", ""): msg for msg in self.messages}
            for msg in other.messages:
                by_id[msg.get("id", "")] = msg
            self.messages = list(by_id.values())


def _children(element: ElementTree.Element, name: str) -> list[ElementTree.Element]:
    return [child for child in element if local_name(child.tag) == name]


def _message(element: ElementTree.Element) -> dict[str, str]:
    payload = {key: value for key, value in element.attrib.items() if value}
    text = (element.text or "").strip()
    if text:
        payload["text"] = text
    return payload


def parse_timetable(xml_text: str, *, station_eva: str, station_name: str) -> list[StopState]:
    if not xml_text or not xml_text.strip():
        return []
    root = ElementTree.fromstring(xml_text)
    timetable = root if local_name(root.tag) == "timetable" else root.find(".//{*}timetable")
    if timetable is None:
        if local_name(root.tag) != "timetable":
            return []
        timetable = root
    name = timetable.attrib.get("station") or station_name
    eva = timetable.attrib.get("eva") or station_eva
    stops: list[StopState] = []
    for node in _children(timetable, "s"):
        stop_id = node.attrib.get("id")
        if not stop_id:
            continue
        stop = StopState(stop_id=stop_id, station_eva=str(eva), station_name=name)
        labels = _children(node, "tl")
        if labels:
            stop.trip = dict(labels[0].attrib)
        arrivals = _children(node, "ar")
        if arrivals:
            stop.arrival = EventState(dict(arrivals[0].attrib))
        departures = _children(node, "dp")
        if departures:
            stop.departure = EventState(dict(departures[0].attrib))
        stop.messages = [_message(msg) for msg in _children(node, "m")]
        stops.append(stop)
    return stops


def endpoint(path: str | None, *, first: bool) -> str | None:
    if not path:
        return None
    parts = [part for part in path.split("|") if part]
    if not parts:
        return None
    return parts[0] if first else parts[-1]


def delay_minutes(planned: datetime | None, changed: datetime | None, cancelled: bool) -> int | None:
    if cancelled or planned is None or changed is None:
        return None
    return int((changed - planned).total_seconds() // 60)


def event_record(
    stop: StopState,
    kind: str,
    event: EventState,
    *,
    fetched_at: datetime,
    latitude: float,
    longitude: float,
    role: str,
) -> dict | None:
    if event.planned is None and event.changed is None and not event.cancelled:
        return None
    path = event.attrs.get("cpth") or event.attrs.get("ppth")
    origin = endpoint(path, first=True) if kind == "arrival" else None
    destination = endpoint(path, first=False) if kind == "departure" else None
    category = stop.trip.get("c")
    number = stop.trip.get("n")
    line = event.attrs.get("l")
    if not line and category and number:
        line = f"{category} {number}"
    return {
        "source": "iris",
        "fetched_at": fetched_at.isoformat(timespec="seconds"),
        "station_eva": stop.station_eva,
        "station_name": stop.station_name,
        "role": role,
        "latitude": latitude,
        "longitude": longitude,
        "stop_id": stop.stop_id,
        "category": category,
        "number": number,
        "line": line,
        "event": kind,
        "planned_time": format_dt(event.planned),
        "changed_time": format_dt(event.changed),
        "delay_min": delay_minutes(event.planned, event.changed, event.cancelled),
        "planned_platform": event.attrs.get("pp"),
        "changed_platform": event.attrs.get("cp"),
        "status": event.status,
        "cancelled": event.cancelled,
        "hidden": event.attrs.get("hi") == "1",
        "origin": origin,
        "destination": destination,
        "messages": stop.messages,
    }


def records_for_stop(
    stop: StopState,
    *,
    fetched_at: datetime,
    latitude: float,
    longitude: float,
    role: str,
) -> list[dict]:
    rows: list[dict] = []
    if stop.arrival is not None:
        row = event_record(
            stop, "arrival", stop.arrival,
            fetched_at=fetched_at, latitude=latitude, longitude=longitude, role=role,
        )
        if row:
            rows.append(row)
    if stop.departure is not None:
        row = event_record(
            stop, "departure", stop.departure,
            fetched_at=fetched_at, latitude=latitude, longitude=longitude, role=role,
        )
        if row:
            rows.append(row)
    return rows


def latest_planned(stop: StopState) -> datetime | None:
    times = []
    if stop.arrival and stop.arrival.planned:
        times.append(stop.arrival.planned)
    if stop.departure and stop.departure.planned:
        times.append(stop.departure.planned)
    return max(times) if times else None


def prune_stops(stops: dict[str, StopState], *, now: datetime, keep: timedelta = timedelta(hours=3)) -> None:
    cutoff = now - keep
    stale = [
        stop_id
        for stop_id, stop in stops.items()
        if (planned := latest_planned(stop)) is not None and planned < cutoff
    ]
    for stop_id in stale:
        del stops[stop_id]
