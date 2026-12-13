#!/usr/bin/env bash
set -euo pipefail

COMPOSE="docker compose -f deploy/docker/docker-compose.chaos.yaml"

cleanup() {
  echo ">>> зачистка окружения"
  $COMPOSE down -v --remove-orphans
}
trap cleanup EXIT

echo ">>> подъём чистого окружения"
$COMPOSE down -v --remove-orphans
$COMPOSE up -d

echo ">>> ожидание готовности API toxiproxy"
deadline=$((SECONDS + 60))
until curl -sf http://localhost:8475/proxies >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then
    echo ">>> toxiproxy API не ответил за 60s"
    exit 1
  fi
  sleep 2
done
echo ">>> toxiproxy готов"

echo ">>> создание прокси до брокера (19092 → kafka:9092)"
curl -sf -X POST http://localhost:8475/proxies \
  -d '{"name":"eventpipe-kafka-test","listen":"0.0.0.0:19092","upstream":"kafka:9092"}' \
  -o /dev/null
echo ">>> прокси создан"

echo ">>> ожидание готовности Kafka через toxiproxy"
deadline=$((SECONDS + 120))
until TEST_KAFKA_BROKERS=localhost:19092 go test -tags=chaos -count=1 -run TestProducer_Ping ./internal/produce/ >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then
    echo ">>> брокер не поднялся за 120s"
    exit 1
  fi
  sleep 2
done
echo ">>> брокер готов"

echo ">>> прогрев group coordinator (создание/описание группы)"
for i in $(seq 1 60); do
  timeout 30 docker exec eventpipe-kafka-chaos /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group warmup-group >/dev/null 2>&1 && break
  sleep 2
done
echo ">>> координатор готов"

# ============================================================
# СЦЕНАРИЙ 1 (П33): kill Kafka посреди publish → клиент получил ошибку,
#                   событие не потеряно после восстановления.
# Проверяется через toxiproxy (партиционирование): обрыв канала,
# затем восстановление. Запускаются ТОЛЬКО chaos-тесты (TestChaos_*).
# ============================================================
echo ">>> [П33/1] kill Kafka посреди publish (toxiproxy)"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_TOXIPROXY=http://localhost:8475 \
  go test -tags=chaos -count=1 -race -p 1 -run '^TestChaos_' "$@" ./internal/produce/

# ============================================================
# СЦЕНАРИЙ 2 (П33): Kafka переподключился между батчами (e2e).
# Проверяется через toxiproxy: партиционирование канала,
# затем восстановление. Тест: e2e (TestPipeline_KafkaReconnect_BetweenBatches).
# ============================================================
echo ">>> [П33/2] e2e reconnect: Kafka переподключился между батчами"

echo ">>> ожидание готовности Postgres (pg_isready)"
deadline=$((SECONDS + 120))
until docker exec eventpipe-postgres-chaos pg_isready -U postgres -d eventpipe >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then
    echo ">>> Postgres не поднялся за 120s"
    exit 1
  fi
  sleep 2
done
echo ">>> Postgres готов"

# Готовим схему в chaos-Postgres (таблица events), чтобы consume мог писать.
docker exec eventpipe-postgres-chaos psql -U postgres -d eventpipe -c "
CREATE TABLE IF NOT EXISTS events (
    source TEXT NOT NULL,
    id TEXT NOT NULL,
    type TEXT NOT NULL,
    payload JSONB,
    created_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE(source, id)
);
" >/dev/null
echo ">>> таблица events создана"

TEST_KAFKA_BROKERS=localhost:19093 \
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:15432/eventpipe?sslmode=disable \
EVENTPIPE_TOXIPROXY_ADDR=http://localhost:8475 \
TEST_TOXI_TARGET=kafka:9092 \
EVENTPIPE_TOXI_PORT=19093 \
  go test -race -count=1 ./e2e/ -run TestPipeline_KafkaReconnect_BetweenBatches

# ============================================================
# СЦЕНАРИЙ 3 (П33): kill consumerd посреди батча → перезапуск →
#                   ноль потерь/дублей.
# Проверяется: SIGKILL консьюмера между декодом и коммитом,
# затем рестарт; дедуп отсекает повторную доставку.
# Тест: internal/consume (TestConsume_DedupKillMidflight).
# ============================================================
echo ">>> [П33/3] kill consumerd посреди батча (дедуп, ноль потерь)"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:15432/eventpipe?sslmode=disable \
TEST_REDIS_ADDR=localhost:16379 \
  go test -tags=chaos -count=1 -race ./internal/consume/ -run 'TestConsume_DedupKillMidflight|TestConsume_DedupFailOpen_KillRedis'

# ============================================================
# СЦЕНАРИЙ 4 (П33): kill Redis → consumerd деградирует мягко,
#                   дубли ловит уникальный индекс.
# Проверяется: kill Redis через docker stop, публикация дубликата,
# в БД одна строка.
# Тест: internal/consume (TestConsume_DedupFailOpen_KillRedis).
# ============================================================
echo ">>> [П33/4] kill Redis (fail-open, дедуп через уникальный индекс)"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:15432/eventpipe?sslmode=disable \
TEST_REDIS_ADDR=localhost:16379 \
  go test -tags=chaos -count=1 -race ./internal/consume/ -run TestConsume_DedupFailOpen_KillRedis

# ============================================================
# СЦЕНАРИЙ 5 (П8/П33): kill брокера → health деградирован,
#                      поднять → ok.
# Тест: internal/ingest (TestMetrics_KillBroker).
# ============================================================
echo ">>> [П33/5] kill-тест наблюдаемости (health деградация)"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_KAFKA_CONTAINER=eventpipe-kafka-chaos \
  go test -tags=chaos -count=1 ./internal/ingest/ -run TestMetrics_KillBroker -v

echo ">>> ВСЕ СЦЕНАРИИ П33 ПРОЙДЕНЫ"