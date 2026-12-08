#!/usr/bin/env bash
# П28: стенд с нуля без ручных шагов — снос, сборка, подъём, ожидание health.
set -euo pipefail
cd "$(dirname "$0")/../.."

echo "== снос старого стенда (с данными) =="
docker compose --profile chaos down -v --remove-orphans

echo "== сборка + подъём + ожидание health =="
docker compose --profile chaos up -d --build --wait

echo "== статус =="
docker compose ps

echo "== топики (созданы topic-init, не руками) =="
docker exec eventpipe-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --list

./scripts/dev/e2e_smoke.sh
echo "OK: П28 — стенд поднят с нуля без ручных шагов"
