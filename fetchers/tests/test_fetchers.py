import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from gabi_fetchers.openboards import record_from_entry, records_from_payload
from gabi_fetchers.publish import JsonlArchivePublisher
from gabi_fetchers.stations import Station, load_stations
from gabi_fetchers.weather import observations_from_payload

BERLIN = ZoneInfo("Europe/Berlin")


class OpenBoardsParseTest(unittest.TestCase):
    def test_departure_delay_and_platform(self) -> None:
        station = Station("8002549", "Hamburg Hbf", "hub", 53.55, 10.0)
        entry = {
            "timeSchedule": "2026-11-26T18:10:00+01:00",
            "time": "2026-11-26T18:18:00+01:00",
            "platformSchedule": {"name": "12"},
            "platform": {"name": "11"},
            "transport": {
                "type": "HIGH_SPEED_TRAIN",
                "journeyNumber": "75",
                "line": {"name": "ICE 75"},
                "journeyID": "journey-ice-75",
            },
            "journeyInfo": {"destination": {"name": "Berlin Hbf", "evaNumber": "8011160"}},
            "messages": [{"text": "Witterungsbedingte Beeinträchtigung"}],
        }
        row = record_from_entry(
            entry,
            event="departure",
            station=station,
            fetched_at=datetime(2026, 11, 26, 18, 0, tzinfo=BERLIN),
        )
        assert row is not None
        self.assertEqual(row["source"], "open-boards")
        self.assertEqual(row["delay_min"], 8)
        self.assertEqual(row["line"], "ICE 75")
        self.assertEqual(row["destination"], "Berlin Hbf")
        self.assertEqual(row["planned_platform"], "12")
        self.assertEqual(row["changed_platform"], "11")
        self.assertEqual(row["stop_id"], "journey-ice-75:departure")
        self.assertFalse(row["cancelled"])

    def test_payload_filters_to_known_stations(self) -> None:
        stations = {
            "8002549": Station("8002549", "Hamburg Hbf", "hub", 53.55, 10.0),
        }
        payload = {
            "arrivals": [
                {
                    "stopPlace": {"evaNumber": "8002549"},
                    "timeSchedule": "2026-11-26T18:05:00+01:00",
                    "time": "2026-11-26T18:05:00+01:00",
                    "transport": {"type": "REGIONAL_TRAIN", "line": {"name": "RE8"}},
                    "journeyInfo": {"origin": {"name": "Lüneburg"}},
                },
                {
                    "stopPlace": {"evaNumber": "8011160"},
                    "timeSchedule": "2026-11-26T18:05:00+01:00",
                    "time": "2026-11-26T18:05:00+01:00",
                    "transport": {"line": {"name": "ICE 1"}},
                },
            ]
        }
        rows = records_from_payload(
            payload,
            event="arrival",
            stations_by_eva=stations,
            fetched_at=datetime(2026, 11, 26, 18, 0, tzinfo=BERLIN),
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["origin"], "Lüneburg")
        self.assertEqual(rows[0]["delay_min"], 0)


class StationsTest(unittest.TestCase):
    def test_hamburg_only_defaults(self) -> None:
        stations = load_stations()
        self.assertTrue(all("Hamburg" in s.name or s.name == "Harburg Rathaus" for s in stations))
        self.assertNotIn("8000238", {s.eva for s in stations})


class WeatherTest(unittest.TestCase):
    def test_zip_locations_in_request_order(self) -> None:
        stations = [
            Station("8002549", "Hamburg Hbf", "hub", 53.55, 10.0),
            Station("8000147", "Hamburg-Harburg", "hub", 53.45, 9.99),
        ]
        payload = [
            {"current": {"time": "2026-11-20T18:15", "temperature_2m": 1.6, "wind_speed_10m": 11.4}},
            {"current": {"time": "2026-11-20T18:15", "temperature_2m": 1.2, "precipitation": 0.4}},
        ]
        rows = observations_from_payload(
            payload, stations, fetched_at=datetime(2026, 11, 20, 18, 16, tzinfo=BERLIN)
        )
        self.assertEqual(rows[0]["station_eva"], "8002549")
        self.assertEqual(rows[0]["temperature_c"], 1.6)
        self.assertEqual(rows[1]["precipitation_mm"], 0.4)
        self.assertEqual(rows[1]["station_name"], "Hamburg-Harburg")


class JsonlArchiveTest(unittest.TestCase):
    def test_appends_one_line_per_record_per_topic(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            archive = JsonlArchivePublisher(tmp)
            archive.publish("iris.stops", "a", {"delay_min": 3, "origin": "Lüneburg"})
            archive.publish("iris.stops", "b", {"delay_min": 0})
            archive.publish("weather.observations", "c", {"temperature_c": 1.5})
            archive.flush()
            archive.close()

            iris_files = list(Path(tmp, "iris.stops").glob("*.jsonl"))
            self.assertEqual(len(iris_files), 1)
            lines = iris_files[0].read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(
                json.loads(lines[0]),
                {"topic": "iris.stops", "key": "a", "delay_min": 3, "origin": "Lüneburg"},
            )
            self.assertEqual(len(list(Path(tmp, "weather.observations").glob("*.jsonl"))), 1)


if __name__ == "__main__":
    unittest.main()
