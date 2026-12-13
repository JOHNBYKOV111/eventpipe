#!/usr/bin/env bash
set -euo pipefail

# scripts/load/loadgen.sh — П34: запуск нагрузки и сбор метрик.
#
# Режимы:
#   по длительности (soak, по умолчанию): ./scripts/load/loadgen.sh -duration 12m
#   по количеству:                        ./scripts/load/loadgen.sh -n 300000
#
# Результат: /tmp/loadgen-result.json — его пишет сам loadgen.
# Скрипт читает только этот JSON (не лог) и печатает вердикт DoD.
#
# Переменные окружения:
#   ENDPOINT          — адрес ingestd (по умолчанию localhost:50051)
#   LOADGEN_DURATION  — длительность soak по умолчанию (по умолчанию 12m)
#   LOADGEN_WORKERS   — число воркеров (по умолчанию 8)
#   EVENTPIPE_AUTH_DEV_KEY — если установлена, ключ передаётся loadgen

command -v jq >/dev/null || { echo ">>> нужен jq"; exit 1; }
command -v go  >/dev/null || { echo ">>> нужен go";  exit 1; }

OUT="/tmp/loadgen-result.json"
ARGS=("$@")

# Без аргументов — дефолтный soak-профиль П34: 12 минут, 8 воркеров
# (конфигурация единственного подтверждённого прогона, как в soak.yml).
if [ ${#ARGS[@]} -eq 0 ]; then
  ARGS=(-duration "${LOADGEN_DURATION:-12m}" -workers "${LOADGEN_WORKERS:-8}")
fi

if [ ! -x ./bin/loadgen ]; then
  echo ">>> сборка bin/loadgen"
  go build -o bin/loadgen ./cmd/loadgen
fi

echo ">>> loadgen: ${ARGS[*]} endpoint=${ENDPOINT:-localhost:50051}"

AUTH_ARGS=()
if [[ -n "${EVENTPIPE_AUTH_DEV_KEY:-}" ]]; then
  AUTH_ARGS=(-key "$EVENTPIPE_AUTH_DEV_KEY")
fi

# loadgen сам пишет итоговый JSON в $OUT и читаемую сводку в stdout.
./bin/loadgen -out "$OUT" -endpoint "${ENDPOINT:-localhost:50051}" "${AUTH_ARGS[@]}" "${ARGS[@]}"

# Единственный источник правды — JSON от loadgen, не лог. // 0 — на случай неполных полей.
RPS=$(jq -r '.rps // 0' "$OUT")
P99=$(jq -r '.p99_latency_ms // 0' "$OUT")
PUBLISHED=$(jq -r '.published // 0' "$OUT")
ELAPSED=$(jq -r '.elapsed_seconds // 0' "$OUT")

echo ">>> RPS: $RPS, p99: ${P99}ms, published: $PUBLISHED, elapsed: ${ELAPSED}s"
echo ">>> результат: $OUT"

# DoD П34: RPS >= 5000, p99 ingest <= 10ms. Soak не блокирует, но вердикт явный.
DOD=PASS
awk "BEGIN{exit ($RPS >= 5000) ? 0 : 1}" || DOD=FAIL
awk "BEGIN{exit ($P99 <= 10) ? 0 : 1}" || DOD=FAIL
echo ">>> DoD П34: $DOD"
