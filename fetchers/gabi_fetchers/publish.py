from __future__ import annotations

import json
import logging
from typing import Protocol

log = logging.getLogger("gabi.fetchers")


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


def publisher_for(*, bootstrap: str, dry_run: bool) -> Publisher:
    if dry_run:
        return StdoutPublisher()
    log.info("kafka bootstrap %s", bootstrap)
    return KafkaPublisher(bootstrap)
