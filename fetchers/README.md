# Fetcher

Zwei Poller für das Hamburger Verspätungs-×-Wetter-System. Sie schreiben JSON nach Kafka und laufen neben der bestehenden Compose-Datei unter `~/gabi`.

| Poller | Quelle | Topic | Rhythmus |
| --- | --- | --- | --- |
| `iris` / `boards` | **OpenBoards** arrivals + departures (`DB-Client-Id` + `DB-Api-Key`) | `iris.stops` | alle 60s, Zeitfenster `OPENBOARDS_WINDOW_MINUTES` (Default 90) |
| `weather` | Open-Meteo current, gleiche Stationen | `weather.observations` | alle 10min, eine Anfrage für alle Koordinaten |

Unveränderte Snapshots werden nicht erneut geschickt. Kafka-Key ist `eva:stop_id:event` bzw. die EVA fürs Wetter.

Stationen nur Hamburg: Hbf `8002549`, Dammtor, Altona, Harburg, Berliner Tor, Bergedorf, Neugraben, Hasselbrook, Ohlsdorf, Harburg Rathaus. Enger ziehen mit `STATIONS=8002549,8002548`.

Pro Zyklus: 10 Stationen × (arrivals + departures) = 20 OpenBoards-POSTs.

## Keys

Die Anwendung muss das Produkt **OpenBoards** abonniert haben (nicht mehr Timetables/IRIS). Client ID und API Key kommen in `fetchers/.env`.

## Lokal ohne Kafka

```bash
cd fetchers
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # DB_CLIENT_ID und DB_API_KEY eintragen

python -m gabi_fetchers boards --once --dry-run
python -m gabi_fetchers weather --once --dry-run
```

## Auf dem Server

```bash
docker compose -f docker-compose.yml -f fetchers/docker-compose.yml up -d --build
```

## Ereignis

`iris.stops`: eine Zeile pro Ankunft oder Abfahrt (`source=open-boards`), mit `planned_time`, `changed_time`, `delay_min`, `cancelled`, Gleis, Linie, Herkunft oder Ziel.

`weather.observations`: eine Zeile pro Station. Join später über `station_eva` und Zeit.

LLM-Nutzung: Implementierung mit Unterstützung eines Sprachmodells (laut Praktikumsaufgabe deklarieren).
