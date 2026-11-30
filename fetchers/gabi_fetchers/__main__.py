from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path

from gabi_fetchers.config import Settings
from gabi_fetchers.openboards import OpenBoardsClient, OpenBoardsPoller
from gabi_fetchers.publish import publisher_for
from gabi_fetchers.stations import load_stations
from gabi_fetchers.weather import WeatherPoller


def _load_dotenv() -> None:
    candidates = [
        Path.cwd() / ".env",
        Path.cwd() / "fetchers" / ".env",
        Path(__file__).resolve().parents[1] / ".env",
    ]
    for path in candidates:
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or "=" not in stripped:
                continue
            key, value = stripped.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("'\""))
        return


def main(argv: list[str] | None = None) -> None:
    _load_dotenv()
    parser = argparse.ArgumentParser(
        prog="gabi_fetchers",
        description="OpenBoards and Open-Meteo pollers for GABI",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("iris", "boards", "weather"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--once", action="store_true", help="Run a single cycle and exit")
        cmd.add_argument("--dry-run", action="store_true", help="Print JSON lines instead of writing Kafka")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings.from_env()
    stations = load_stations()
    publisher = publisher_for(
        bootstrap=settings.kafka_bootstrap,
        dry_run=args.dry_run,
        archive_dir=settings.archive_dir,
    )

    if args.command in ("iris", "boards"):
        settings.require_db_credentials()
        OpenBoardsPoller(
            settings,
            stations,
            publisher,
            OpenBoardsClient(settings.db_client_id, settings.db_api_key),
        ).run(once=args.once)
        return
    WeatherPoller(settings, stations, publisher).run(once=args.once)


if __name__ == "__main__":
    main()
