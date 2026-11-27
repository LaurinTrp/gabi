#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
USER="${CLICKHOUSE_USER:-gabi}"
PASS="${CLICKHOUSE_PASSWORD:-change_me}"
HOST="${CLICKHOUSE_HTTP:-http://127.0.0.1:8123/}"

# ClickHouse HTTP has no portable multiquery flag across versions — send one statement at a time.
python3 - <<'PY' "$ROOT/clickhouse/init/01_schema.sql" "$HOST" "$USER" "$PASS"
import sys, urllib.request, base64
from pathlib import Path

sql_path, host, user, password = sys.argv[1:5]
raw = Path(sql_path).read_text()
statements = []
buf = []
for line in raw.splitlines():
    stripped = line.strip()
    if not stripped or stripped.startswith("--"):
        continue
    buf.append(line)
    if stripped.endswith(";"):
        statements.append("\n".join(buf).rstrip().rstrip(";").strip())
        buf = []
if buf:
    statements.append("\n".join(buf).strip())

auth = base64.b64encode(f"{user}:{password}".encode()).decode()
for stmt in statements:
    if not stmt:
        continue
    req = urllib.request.Request(
        host,
        data=stmt.encode(),
        headers={"Authorization": f"Basic {auth}"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        resp.read()
    preview = " ".join(stmt.split())[:72]
    print(f"ok: {preview}")
print("schema applied")
PY
