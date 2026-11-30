from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    return int(raw)


@dataclass(frozen=True)
class Settings:
    db_client_id: str
    db_api_key: str
    kafka_bootstrap: str
    topic_iris: str
    topic_weather: str
    iris_poll_seconds: int
    openboards_window_minutes: int
    weather_poll_seconds: int
    archive_dir: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            db_client_id=os.environ.get("DB_CLIENT_ID", "").strip(),
            db_api_key=os.environ.get("DB_API_KEY", "").strip(),
            kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9094").strip(),
            topic_iris=os.environ.get("KAFKA_TOPIC_IRIS", "iris.stops").strip(),
            topic_weather=os.environ.get("KAFKA_TOPIC_WEATHER", "weather.observations").strip(),
            iris_poll_seconds=_env_int("IRIS_POLL_SECONDS", 60),
            openboards_window_minutes=_env_int("OPENBOARDS_WINDOW_MINUTES", 90),
            weather_poll_seconds=_env_int("WEATHER_POLL_SECONDS", 600),
            archive_dir=os.environ.get("ARCHIVE_DIR", "").strip(),
        )

    def require_db_credentials(self) -> None:
        if not self.db_client_id or not self.db_api_key:
            raise SystemExit("DB_CLIENT_ID and DB_API_KEY are required (OpenBoards; see fetchers/.env.example)")
