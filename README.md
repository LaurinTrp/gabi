# GABI — Verspätungen × Wetter (Hamburg)

Analytisches Big-Data-Informationssystem (HAW DAD Praktikum): IRIS-Halte und Open-Meteo-Wetter **im Hamburger Stadtgebiet** über Kafka, Spark-Join, ClickHouse + MinIO.

Siehe [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Stack starten

```bash
./scripts/apply_clickhouse_schema.sh
docker compose up -d --build
```

Die Root-`docker-compose.yml` bindet Fetcher und Analytics ein; der Deploy-Workflow startet bei jedem Push auf `main` den kompletten Stack.

Details: [analytics/README.md](analytics/README.md), [fetchers/README.md](fetchers/README.md).
# deploy test Fri Nov 30 13:51
