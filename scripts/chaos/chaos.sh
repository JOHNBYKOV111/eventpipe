set -euo pipefail

COMPOSE="docker compose -f deploy/docker/docker-compose.chaos.yaml"

cleanup() {
  echo ">>> зачистка окружения"
  $COMPOSE down -v --remove-orphans
}
trap cleanup EXIT   # сработает при любом выходе: успех, фейл, прерывание

echo ">>> подъём чистого окружения"
$COMPOSE down -v --remove-orphans   # снести всё, что осталось от прошлых прогонов
$COMPOSE up -d

echo ">>> ожидание готовности API toxiproxy"
deadline=$((SECONDS + 60))
until curl -sf http://localhost:8474/proxies >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then
    echo ">>> toxiproxy API не ответил за 60s — смотри логи: docker compose -f deploy/docker/docker-compose.chaos.yaml logs toxiproxy"
    exit 1
  fi
  sleep 2
done
echo ">>> toxiproxy готов"

echo ">>> создание прокси до брокера (19092 → kafka:9092)"
# Прокси нужен ДО пинга брокера: без него на 19092 никто не слушает.
# Тесты не пострадают: createKafkaProxy удаляет stale-прокси и создаёт свой.
curl -sf -X POST http://localhost:8474/proxies \
  -d '{"name":"eventpipe-kafka-test","listen":"0.0.0.0:19092","upstream":"kafka:9092"}' \
  -o /dev/null
echo ">>> прокси создан"

echo ">>> ожидание готовности Kafka через toxiproxy"
deadline=$((SECONDS + 120))
until TEST_KAFKA_BROKERS=localhost:19092 go test -count=1 -run TestProducer_Ping ./internal/produce/ >/dev/null 2>&1; do
  if [ $SECONDS -ge $deadline ]; then
    echo ">>> брокер не поднялся за 120s — смотри логи: docker compose -f deploy/docker/docker-compose.chaos.yaml logs kafka"
    exit 1
  fi
  sleep 2
done
echo ">>> брокер готов"

echo ">>> тесты"
TEST_KAFKA_BROKERS=localhost:19092 TEST_TOXIPROXY=http://localhost:8474 \
  go test -count=1 -race "$@" ./...
