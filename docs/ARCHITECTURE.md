# GABI — Architektur

**Fachliche Fragestellung:** Wie korrelieren Niederschlag, Windböen und Sichtweite mit Ankunfts-/Abfahrtsverspätungen im Hamburger Stadtgebiet (Hubs und Stadtteilbahnhöfe; zeitlicher Join ±30 min vor / +15 min nach der Wetterbeobachtung)?

**Vorgehensmodell:** Iterativ (kurze Inkremente: Ingest → Lake/Warehouse → Join/DQ → Visualisierung). LLM-Unterstützung bei Implementierung und Doku (laut Praktikumsaufgabe deklarieren).

## Schichten

| Schicht | Technologie | Rolle |
| --- | --- | --- |
| Ingest | Python fetchers (OpenBoards, Open-Meteo) | Polling, Dedup, Publish |
| Messaging | Apache Kafka (KRaft, 3 Partitionen) | Entkopplung, Replay |
| Compute | Spark 3.5 (1 Master + 2 Worker) | Structured Streaming, Join, DQ |
| Lake | Shared volume `/lake` (Parquet) | Roh + Fact (MinIO later if needed) |
| Warehouse | ClickHouse | analytische Tabellen |
| Metastore/Ops | Postgres (reserviert), Kafka UI, Spark UI | Betrieb |

## Datenfluss

```text
OpenBoards ──► iris-fetcher ──► kafka:iris.stops ──┐
                                                    ├─► Spark join job ──► ClickHouse (iris / weather / fact / dq)
Open-Meteo ──► weather-fetcher ► kafka:weather… ──┘               └──► /lake Parquet
```

Join-Schlüssel: `station_eva` + Zeitfenster um `event_time` (OpenBoards: `changed_time` sonst `planned_time`) und `observation_time` (Wetter).

## Verteilt / skaliert

- Kafka: Partitionen pro Topic (Key = EVA → Station sticky)
- Spark: zwei Worker, Shuffle-Partitionen konfigurierbar
- ClickHouse: MergeTree, monatlich partitioniert

## Pflicht / Bonus (Praktikum)

| Anforderung | Umsetzung |
| --- | --- |
| (a) DB oder Kafka | Kafka (+ ClickHouse, Postgres) |
| (b) verteilt/skaliert | Kafka + Spark-Cluster |
| (c) Spark | `spark-join` Structured Streaming |
| (d) dokumentierte Architektur | dieses Dokument |
| Bonus | automatisierte DQ-Metriken in `gabi.dq_metrics` |

## Stationen (nur Hamburg)

Siehe `fetchers/gabi_fetchers/stations.py`: Hbf, Dammtor, Altona, Harburg, Berliner Tor, Bergedorf, Neugraben, Hasselbrook, Ohlsdorf, Harburg Rathaus.
