# Analytics overlay (Spark + MinIO + ClickHouse schema)

## Start (auf dem Server, aus `~/gabi`)

```bash
# Schema auf bestehendem ClickHouse-Volume (Init läuft nur bei leerem Volume):
curl -sS -u gabi:change_me 'http://127.0.0.1:8123/?multiquery=1' \
  --data-binary @clickhouse/init/01_schema.sql

docker compose \
  -f docker-compose.yml \
  -f fetchers/docker-compose.yml \
  -f analytics/docker-compose.yml \
  up -d --build
```

UIs (nur localhost auf dem Server):

| Dienst | URL |
| --- | --- |
| Kafka UI | http://127.0.0.1:8080 |
| Spark Master UI | http://127.0.0.1:8081 |
| ClickHouse HTTP | http://127.0.0.1:8123 |
| Parquet lake | Docker volume `gabi_lake-data` → `/lake` in Spark containers |

## Smoke checks

```bash
docker compose -f docker-compose.yml -f fetchers/docker-compose.yml -f analytics/docker-compose.yml ps
docker logs -f spark-join
curl -sS -u gabi:change_me 'http://127.0.0.1:8123/?query=SELECT%20metric%2C%20value%2C%20checked_at%20FROM%20gabi.dq_metrics%20ORDER%20BY%20checked_at%20DESC%20LIMIT%2020'
curl -sS -u gabi:change_me 'http://127.0.0.1:8123/?query=SELECT%20count()%2C%20avg(delay_min)%20FROM%20gabi.delay_weather_fact'
```

`STARTING_OFFSETS=latest` (Default): Fact-Tabelle füllt sich erst, wenn neue IRIS- und Wetter-Events im Join-Fenster liegen. Für Backfill (Retention ≤72h):

```bash
SPARK_STARTING_OFFSETS=earliest docker compose \
  -f docker-compose.yml -f fetchers/docker-compose.yml -f analytics/docker-compose.yml \
  up -d spark-join
```

Danach Checkpoints unter Volume `spark-checkpoints` ggf. leeren, wenn Offsets neu gesetzt werden sollen.

## Env

Optionale Variablen in `~/gabi/.env`:

```bash
MINIO_ROOT_USER=gabi
MINIO_ROOT_PASSWORD=gabi_minio_change_me
CLICKHOUSE_USER=gabi
CLICKHOUSE_PASSWORD=change_me
SPARK_WORKER_MEMORY=2G
SPARK_WORKER_CORES=2
JOIN_LOOKBACK_MINUTES=30
SPARK_STARTING_OFFSETS=latest
```
