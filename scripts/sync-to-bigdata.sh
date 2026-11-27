#!/usr/bin/env bash
# Push local gabi-from-server → bigdata:~/gabi and bring analytics up.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="${GABI_SSH_HOST:-bigdata}"
REMOTE="${GABI_REMOTE_DIR:-~/gabi}"

rsync -avz --delete \
  --exclude venv \
  --exclude .venv \
  --exclude '__pycache__' \
  --exclude .git \
  --exclude compose-status.txt \
  --exclude .env \
  --exclude 'fetchers/.env' \
  "${ROOT}/" "${HOST}:${REMOTE}/"

ssh "${HOST}" bash -s <<EOF
set -euo pipefail
cd ${REMOTE}
chmod +x scripts/*.sh spark/entrypoint.sh || true
./scripts/apply_clickhouse_schema.sh
docker compose \\
  -f docker-compose.yml \\
  -f fetchers/docker-compose.yml \\
  -f analytics/docker-compose.yml \\
  up -d --build
docker compose \\
  -f docker-compose.yml \\
  -f fetchers/docker-compose.yml \\
  -f analytics/docker-compose.yml \\
  ps
EOF
