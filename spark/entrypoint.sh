#!/usr/bin/env bash
set -euo pipefail

MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"

python3 - <<'PY'
import os, socket, time
raw = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077").removeprefix("spark://")
host, port_s = raw.split(":", 1)
port = int(port_s)
print(f"waiting for spark master {host}:{port}", flush=True)
for _ in range(90):
    try:
        socket.create_connection((host, port), timeout=2).close()
        print("spark master is up", flush=True)
        break
    except OSError:
        time.sleep(2)
else:
    raise SystemExit(f"spark master {host}:{port} not reachable")
PY

mkdir -p /lake /checkpoints

echo "submitting join_delay_weather"
exec /opt/spark/bin/spark-submit \
  --master "${MASTER}" \
  --deploy-mode client \
  --name gabi-join-delay-weather \
  --conf "spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS:-6}" \
  --conf spark.sql.session.timeZone=Europe/Berlin \
  /opt/gabi/jobs/join_delay_weather.py
