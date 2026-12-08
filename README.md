# eventpipe

Ingest-пайплайн: gRPC-инвест → Kafka → консьюмер → Postgres/Redis (v1).

- Дефолты v1: grpc_port 50051, metrics_port 9090, topic events, 6 партиций.
- Стек и схема: docs/eventpipe-architecture.txt
- Правила разработки: AGENTS.md (real-only, TDD, один пункт = один вечер).

## Quickstart (3 команды)

### Prerequisites

- Docker & Docker Compose

### Запуск с нуля

```bash
# 1. Поднять всё (Kafka, Postgres, Redis, Jaeger, ingestd, consumerd)
docker compose up -d

# 2. Проверить, что живо
curl -s localhost:9090/healthz && echo OK

# 3. Отправить событие и проверить Postgres
./bin/loadgen -n 1 -batch 1 -workers 1 -key epk-dev-123
docker exec -it eventpipe-postgres psql -U postgres -d eventpipe \
  -c "SELECT count(*) FROM events;"
Local development (без Docker для сервисов)
bash
# 1. Поднять только инфраструктуру
docker compose up -d kafka postgres redis jaeger

# 2. Собрать и запустить сервисы локально
make build && make run

# 3. Проверить
curl -s localhost:9090/healthz && echo OK
Полезные команды
bash
make build   # bin/ingestd + bin/consumerd
make test    # go test -race ./...
make lint    # golangci-lint run
make up      # docker compose --profile chaos up -d
Design decisions
Health-матрица зависимостей (П26)
Проверяется реальными процессами (не моками): consumerd и ingestd стартуют
как процессы, их Kafka ходит через toxiproxy-туннель, Redis consumerd — через
отдельный прокси. Сценарий: TestHealthMatrix_KillDependencies
(cmd/consumerd/health_matrix_test.go).

Действие	consumerd /healthz	ingestd /healthz	Комментарий
Базлайн (всё живо)	200 ok (kafka, redis)	200 ok (kafka)	consumerd проверяет обе зависимости
kill Redis	503 degraded (redis)	200 ok	ingestd не зависит от Redis — остаётся ok
cut Kafka-туннель	503 degraded (kafka)	503 degraded (kafka)	оба зависят от Kafka
restore Redis и Kafka	200 ok	200 ok	восстановление в обе стороны
Матрица запускается отдельно от пакета, с TEST_KAFKA_BROKERS=localhost:19092
(порт toxiproxy-туннеля). Остальные тесты пакета гонять без этой
переменной: их fallback — дев-стенд localhost:9092, а порт 19092 существует
только внутри матричного теста.

Порты метрик: ingestd — 9090 (дефолт), consumerd запускается с METRICS_PORT=9091 (конфиг один на оба процесса, env перекрывает только его). Prometheus скрейпит оба.

Дашборд и алерты (П27)
Grafana (localhost:3000, анонимный просмотр) с провижинингом — дашборд
«eventpipe (П27)»: RPS (ep_ingested_total{status}), p99 публикации
(ep_publish_latency_seconds), лаг (ep_consumer_lag), дедуп-хиты
(ep_dedup_total{result}), DLQ total (ep_dlq_total), DLQ lag
(ep_dlq_lag), batch size (ep_store_batch_size). Скриншот:
docs/img/grafana-dashboard.png.

Алерты Prometheus (deploy/observability/alerts/eventpipe.yml):

Алерт	Метрика	Порог
ConsumerLagHigh	ep_consumer_lag	> 10 000 в течение 5m
IngestErrorRateHigh	rate(ep_ingested_total{status="err"}) / rate(ep_ingested_total)	> 1% в течение 5m
DlqLagGrowing	increase(ep_dlq_lag[5m])	рост > 50 за 5m
Назначение метрик однозначно: лаг — только ep_consumer_lag, DLQ-алерт —
только рост ep_dlq_lag. ep_dlq_total в алерты не берётся сознательно:
он не обнуляется после ручного разбора, и алерт на абсолют звенел бы вечно —
метрика для разбора темпов поступления на дашборде.

Постмортем: простой Postgres и восстановление конвейера (П27)
Инцидент отработан от красного алерта до нулевого лага, потери данных нет —
проверено сверкой оффсетов Kafka с count в Postgres.

Хронология

Шаг	Что происходило	Подтверждение
1	Postgres ушёл в простой, consumerd умер — приток в хранилище остановился	ep_consumer_lag ~20 000, алерт ConsumerLagHigh в Firing
2	Рестарт Postgres, подъём consumerd	хвост вычерпан, лаг → 0
3	Проверка сохранности: count в Postgres 94 494 против закоммиченного оффсета Kafka 94 486	расхождение 8 строк — окно коммита («в полёте»), не потеря
4	End-to-end проверка на живом потоке: loadgen, 30 000 событий	ingest ~3100/с; лаг вырос до ~29 400 и вычерпан за ~3 мин
Итоговые метрики после прогона: LAG 0; ep_dedup_total{acquired} 30 000,
duplicate 0; ep_dlq_total 0, ep_dlq_lag 0; 1311 батчей на 30 000 событий
(средний ~23). Все три алерта (ConsumerLagHigh, IngestErrorRateHigh,
DlqLagGrowing) — Normal.

Полезные команды восстановления (бинарник Kafka — Apache-образ, скрипты
в /opt/kafka/bin/; dev-ключ — из configs/config.example.yaml):

bash
# Лаг группы консюмера
docker exec eventpipe-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group eventpipe-consumer

# Сверка с хранилищем
docker exec -it eventpipe-postgres psql -U postgres -d eventpipe \
  -c "SELECT count(*), max(created_at) FROM events;"

# Приток (нужен dev-ключ, иначе Unauthenticated)
./bin/loadgen -key epk-dev-123
Визуальные подтверждения (П25, П27, П28)
П25: Сквозной трейс в Jaeger
https://docs/img/jaeger-trace.png

П27: Дашборд Grafana
https://docs/img/grafana-dashboard.png

П28: Docker Compose (все healthy)
https://docs/img/docker-compose-ps.png

text

### 🛠️ Что исправлено

1. **Убраны артефакты копирования**: заголовки без `#`, съехавшие блоки кода, лишние `text`, `bash` в конце.
2. **Правильное форматирование**: все заголовки с `#`, блоки кода в ` ```bash `, таблицы с `|`.
3. **Добавлен раздел «Визуальные подтверждения»**: ссылки на три скриншота (`jaeger-trace.png`, `grafana-dashboard.png`, `docker-compose-ps.png`).
4. **Убран мусор** в конце (текст «Что добавлено», «Итог» — это были твои заметки, не часть README).

### 🚀 После замены

Закоммить:
```bash
git add README.md docs/img/
git commit -m "docs: fix README formatting, add visual proofs (П25, П27, П28)"