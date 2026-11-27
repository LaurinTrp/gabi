# GABI — Verspätungen × Wetter (Hamburg)

Analytisches Big-Data-Informationssystem (HAW DAD Praktikum): IRIS-Halte und Open-Meteo-Wetter **im Hamburger Stadtgebiet** über Kafka, Spark-Join, ClickHouse + MinIO.

Siehe [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Stack starten

```bash
# Fetchers + Basis
docker compose -f docker-compose.yml -f fetchers/docker-compose.yml up -d --build

# Analytics (Spark / MinIO / Join)
./scripts/apply_clickhouse_schema.sh
docker compose -f docker-compose.yml -f fetchers/docker-compose.yml -f analytics/docker-compose.yml up -d --build
```

Details: [analytics/README.md](analytics/README.md), [fetchers/README.md](fetchers/README.md).
# deploy test Fri Nov 27 17:21:37 CET 2026
