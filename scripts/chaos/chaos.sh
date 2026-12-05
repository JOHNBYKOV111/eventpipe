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
echo ">>> прогрев group coordinator"
for i in $(seq 1 60); do
  timeout 30 docker exec eventpipe-kafka-chaos /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 2
done

echo ">>> хаос-тесты"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_TOXIPROXY=http://localhost:8475 \
  go test -tags=chaos -count=1 -race "$@" ./internal/produce/

echo ">>> e2e reconnect: Kafka переподключился между батчами (П23)"
TEST_KAFKA_BROKERS=localhost:19093 \
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:15432/eventpipe?sslmode=disable \
EVENTPIPE_TOXIPROXY_ADDR=http://localhost:8475 \
TEST_TOXI_TARGET=kafka:9092 \
EVENTPIPE_TOXI_PORT=19093 \
  go test -race -count=1 ./e2e/ -run TestPipeline_KafkaReconnect_BetweenBatches

echo ">>> kill-тест наблюдаемости (П8)"
TEST_KAFKA_BROKERS=localhost:19092 \
TEST_KAFKA_CONTAINER=eventpipe-kafka-chaos \
  go test -tags=chaos -count=1 ./internal/ingest/ -run TestMetrics_KillBroker -v
