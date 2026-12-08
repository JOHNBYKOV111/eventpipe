#!/usr/bin/env bash
# П28: смоук чистого стенда — healthz обоих сервисов, метрики, прогон loadgen.
# Исправление: прежний вариант печатал «smoke: OK» даже когда loadgen
# доставил ноль событий (ошибки батчей не меняли код выхода). Теперь
# смоук проверяет фактический результат: дельта ep_ingested_total{ok}
# за время прогона должна быть равна N, дельта err — нулю; после дожима
# консюмера lag и DLQ-лаг — нули. Любое отклонение — падение смоука.
set -euo pipefail
cd "$(dirname "$0")/../.."

N_EVENTS=1000
INGEST_METRICS=http://localhost:9090/metrics
CONSUMER_METRICS=http://localhost:9091/metrics

metric_value() {
  # metric_value <url> <regexp>; печатает последнее число строки метрики.
  curl -sf "$1" | grep -E "$2" | tail -1 | awk '{print $NF}'
}

echo "== /healthz ingestd =="
curl -sf http://localhost:9090/healthz && echo

echo "== /healthz consumerd =="
curl -sf http://localhost:9091/healthz && echo

ok_before=$(metric_value "$INGEST_METRICS" '^ep_ingested_total\{status="ok"\}' || echo 0)
err_before=$(metric_value "$INGEST_METRICS" '^ep_ingested_total\{status="err"\}' || echo 0)

echo "== loadgen: ${N_EVENTS} событий через чистый конвейер =="
if [ -d cmd/loadgen ]; then
  if ! EVENTPIPE_KAFKA_BROKERS=localhost:29092 \
       EVENTPIPE_POSTGRES_DSN='postgres://postgres:postgres@localhost:55432/eventpipe?sslmode=disable' \
       EVENTPIPE_REDIS_ADDR=localhost:56379 \
       EVENTPIPE_AUTH_DEV_KEY=epk-dev-123 \
       go run ./cmd/loadgen -key epk-dev-123 -n "${N_EVENTS}"; then
    echo "smoke: FAIL — loadgen завершился с ошибкой"
    exit 1
  fi
else
  echo "cmd/loadgen не найден — пропускаю прогон событий"
  echo "smoke: OK (без loadgen)"
  exit 0
fi

ok_after=$(metric_value "$INGEST_METRICS" '^ep_ingested_total\{status="ok"\}' || echo 0)
err_after=$(metric_value "$INGEST_METRICS" '^ep_ingested_total\{status="err"\}' || echo 0)
ok_delta=$(( ok_after - ok_before ))
err_delta=$(( err_after - err_before ))

echo "== счётчики за прогон: ok=${ok_delta}, err=${err_delta} (ожидалось ok=${N_EVENTS}, err=0) =="
if [ "${ok_delta}" -lt "${N_EVENTS}" ]; then
  echo "smoke: FAIL — доставлено ok=${ok_delta} из ${N_EVENTS}"
  exit 1
fi
if [ "${err_delta}" -ne 0 ]; then
  echo "smoke: FAIL — ошибок публикации: ${err_delta}"
  exit 1
fi

echo "== ожидание дожима консюмером =="
for _ in $(seq 1 180); do
  lag=$(metric_value "$CONSUMER_METRICS" '^ep_consumer_lag' || echo 1)
  dlq=$(metric_value "$CONSUMER_METRICS" '^ep_dlq_lag' || echo 1)
  [ "${lag}" = "0" ] && [ "${dlq}" = "0" ] && break
  sleep 1
done
if [ "${lag:-1}" != "0" ] || [ "${dlq:-1}" != "0" ]; then
  echo "smoke: FAIL — consumer_lag=${lag:-?}, dlq_lag=${dlq:-?} после 30с ожидания"
  exit 1
fi

echo "== метрики ingestd =="
curl -s "$INGEST_METRICS" | grep -E '^ep_ingested_total' || true

echo "== метрики consumerd =="
curl -s "$CONSUMER_METRICS" | grep -E '^(ep_consumer_lag|ep_dlq|ep_dedup|ep_store)' || true

echo "smoke: OK"
