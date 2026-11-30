from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Protocol, TextIO
from zoneinfo import ZoneInfo

log = logging.getLogger("gabi.fetchers")
BERLIN = ZoneInfo("Europe/Berlin")


class Publisher(Protocol):
    def publish(self, topic: str, key: str, value: dict) -> None: ...

    def flush(self) -> None: ...


class StdoutPublisher:
    def publish(self, topic: str, key: str, value: dict) -> None:
        print(json.dumps({"topic": topic, "key": key, **value}, ensure_ascii=False), flush=True)

    def flush(self) -> None:
        return None


class KafkaPublisher:
    def __init__(self, bootstrap: str) -> None:
        from kafka import KafkaProducer

        self._producer = KafkaProducer(
            bootstrap_servers=[server.strip() for server in bootstrap.split(",") if server.strip()],
            key_serializer=lambda key: key.encode("utf-8"),
            value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
            acks="all",
            linger_ms=50,
            retries=5,
        )

    def publish(self, topic: str, key: str, value: dict) -> None:
        self._producer.send(topic, key=key, value=value)

    def flush(self) -> None:
        self._producer.flush()


class JsonlArchivePublisher:
    """Appends every record to <base>/<topic>/<YYYY-MM-DD>.jsonl (Europe/Berlin date)."""

    def __init__(self, base_dir: str | Path) -> None:
        self._base = Path(base_dir)
        self._files: dict[Path, TextIO] = {}

    def _file_for(self, topic: str) -> TextIO:
        day = datetime.now(BERLIN).strftime("%Y-%m-%d")
        path = self._base / topic / f"{day}.jsonl"
        handle = self._files.get(path)
        if handle is None:
            # Day rolled over (or first write): close stale handles for this topic.
            for old_path in [p for p in self._files if p.parent == path.parent]:
                self._files.pop(old_path).close()
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = path.open("a", encoding="utf-8")
            self._files[path] = handle
        return handle

    def publish(self, topic: str, key: str, value: dict) -> None:
        record = {"topic": topic, "key": key, **value}
        self._file_for(topic).write(json.dumps(record, ensure_ascii=False) + "\n")

    def flush(self) -> None:
        for handle in self._files.values():
            handle.flush()
            os.fsync(handle.fileno())

    def close(self) -> None:
        for handle in self._files.values():
            handle.close()
        self._files.clear()


class TeePublisher:
    def __init__(self, *publishers: Publisher) -> None:
        self._publishers = publishers

    def publish(self, topic: str, key: str, value: dict) -> None:
        for publisher in self._publishers:
            publisher.publish(topic, key, value)

    def flush(self) -> None:
        for publisher in self._publishers:
            publisher.flush()


def publisher_for(*, bootstrap: str, dry_run: bool, archive_dir: str = "") -> Publisher:
    if dry_run:
        return StdoutPublisher()
    log.info("kafka bootstrap %s", bootstrap)
    kafka = KafkaPublisher(bootstrap)
    if not archive_dir:
        return kafka
    log.info("archiving raw records to %s", archive_dir)
    return TeePublisher(JsonlArchivePublisher(archive_dir), kafka)
