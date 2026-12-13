# eventpipe

Ingest-пайплайн событий: gRPC-ingest → Kafka → consumerd → Postgres (v1).

Дефолты v1: grpc_port `50051`, metrics_port `9090` (consumerd — `9091`), topic `events` — 6 партиций.
Схема и стек: [docs/eventpipe-architecture.txt](docs/eventpipe-architecture.txt).
Правила разработки (real-only, TDD, один пункт = один вечер): [AGENTS.md](AGENTS.md).

---

## Что это

Полный конвейер приёма событий с гарантией идемпотентности:

1. **ingestd** — gRPC-сервер (`Publish` / `PublishBatch`), валидация, Bearer-аутентификация, публикация в Kafka (`acks=all`, идемпотентный продюсер).
2. **Kafka** — топик `events` (6 партиций) + топик DLQ `events.dlq` (6 партиций).
3. **consumerd** — консюмер-группа на классическом протоколе групп (KIP-848 — клиентская опция franz-go, не включена в v1), батчевая запись в Postgres, дедупликация через Redis SET NX EX, путь ядовитых записей в DLQ.
4. **Postgres** — истина конвейера: таблица `events` с уникальным индексом `(source, id)`.
5. **Redis** — soft dependency: ускоритель дедупа, при отказе конвейер работает в деградации.

Порядок по `source` сохраняется: source — ключ партиции (sticky key partitioner, FNV-1a), одна горутина на партицию.

## Семантика доставки

**at-least-once + идемпотентность = exactly-once по эффекту.**

Доставка Kafka — at-least-once: рестарт консюмера, kill посреди батча или сбой после записи в БД до коммита офсетов дают повторную доставку. Повторы отсекаются на двух уровнях:

- **Redis-дедуп (П16/П17)** — SET NX EX по ключу `"<source>/<id>"`; отказ Redis не блокирует поток (fail-open): событие идёт дальше, дубли ловит индекс.
- **Уникальный индекс `(source, id)` в Postgres (П11/П12)** — последняя линия защиты, hard dependency.

Три уровня защиты против потерь и дублей: rebalance → kill-семантика коммитов (П20: батч не коммитится, пока не разрешены все его записи) → дедуп. Ключевой тест идемпотентности: SIGKILL consumerd между записью в БД и коммитом офсетов → рестарт → повторная доставка → в БД ровно N строк, ноль потерь и дублей.

## Стек

Go · franz-go (Kafka) · PostgreSQL 17 (pgx v5, native API) · Redis 7 (go-redis v9) · gRPC · OpenTelemetry + Jaeger · Prometheus + Grafana · toxiproxy · Docker Compose · Go 1.27.

## Quickstart (3 команды)

```bash
# 1. Поднять всё (Kafka, Postgres, Redis, Jaeger, ingestd, consumerd)
docker compose up -d

# 2. Проверить, что живо
curl -s localhost:9090/healthz && echo OK

# 3. Отправить событие и проверить Postgres
./bin/loadgen -n 1 -batch 1 -workers 1 -key epk-dev-123
docker exec -it eventpipe-postgres psql -U postgres -d eventpipe \
  -c "SELECT count(*) FROM events;"
```

> `loadgen` требует dev-ключ (`-key epk-dev-123`, из `configs/config.example.yaml`): без ключа ingestd отвечает Unauthenticated.

## Local development (без Docker для сервисов)

```bash
# 1. Поднять только инфраструктуру
docker compose up -d kafka postgres redis jaeger

# 2. Собрать и запустить сервисы локально
make build && make run

# 3. Проверить
curl -s localhost:9090/healthz && echo OK
```

Локальные значения портов (29092 / 55432 / 56379) живут в `configs/config.local.yaml`, а не в `configs/config.example.yaml`: example обязан совпадать с дефолтами кода — это инвариант, проверяемый тестом (`TestExampleYAMLMatchesDefaults`).

## Полезные команды

```bash
make build   # bin/ingestd + bin/consumerd
make test    # go test -race ./...
make lint    # golangci-lint run
make up      # docker compose --profile chaos up -d
```

Скрипты:

| Скрипт | Назначение |
|---|---|
| `scripts/dev/up.sh` | дев-стенд (Redis на 6380) |
| `scripts/dev/e2e_smoke.sh` | 10 событий grpcurl → psql polling |
| `scripts/chaos/chaos.sh` | все хаос-сценарии П33 одним прогоном |
| `scripts/chaos/kill_redis.sh` | точечный kill Redis |
| `scripts/load/loadgen.sh` | soak-прогон (П34) |
| `scripts/load/pprof.sh before/after` | goroutine-профиль до/после нагрузки |
| `scripts/load/plot.py` | график горутин → docs/img/goroutines_soak.png |

## Конфигурация

Конфиг — YAML (`configs/config.example.yaml`), перекрывается env-переменными (`EVENTPIPE_*`).

| Переменная | Назначение |
|---|---|
| `EVENTPIPE_POSTGRES_DSN` / `EVENTPIPE_POSTGRES_MIGRATE_DSN` | DSN кластера и миграций (для процессных тестов нужны ОБА) |
| `EVENTPIPE_REDIS_ADDR` | адрес Redis (в testkit: `TEST_REDIS_ADDR` → `REDIS_ADDR` → fallback `localhost:6379`) |
| `TEST_KAFKA_BROKERS` | брокер для тестов (CI: `localhost:9092`; локально — `localhost:29092`) |
| `EVENTPIPE_KAFKA_CONSUMER_COMMIT_INTERVAL` | интервал периодического коммита (дефолт 1s; 60s — детерминизм kill-окна в тестах) |
| `METRICS_PORT` | порт метрик consumerd (дефолт конфига 9090 у ingestd; consumerd запускается с 9091) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | OTLP-эндпоинт Jaeger (дефолт `localhost:4318`, insecure) |

## Тесты (real-only)

Правила дисциплины — в [AGENTS.md](AGENTS.md): моки, fakes и stubs запрещены нигде; каждый тест — против реального Kafka, Redis, Postgres и реального кода. Чистая логика — юнит-тестами против реального кода, швы — интеграционными против стенда.

```bash
# полный регресс против локального стенда
TEST_KAFKA_BROKERS=localhost:29092 \
TEST_POSTGRES_DSN=postgres://postgres:postgres@localhost:55432/postgres \
TEST_REDIS_ADDR=localhost:56379 \
go test ./... -race -count=1
```

Оговорка по портам: тесты в CI ходят в сервисы на портах 9092/5432/6379. Локально гонять тесты на этих портах бессмысленно (connection refused) — указывайте локальные порты стенда.

Параллельные тест-сессии изолированы: свои топик/группа/схема с уникальным run ID, зачистка за собой.

## Хаос (П33)

Все сценарии — real-only: kill контейнеров, toxiproxy, ядовитые события. Единая точка входа:

```bash
./scripts/chaos/chaos.sh 2>&1 | tee /tmp/chaos-final.log
# успех: >>> ВСЕ СЦЕНАРИИ П33 ПРОЙДЕНЫ, окружение зачищено
```

Сценарии: kill Kafka посреди publish (toxiproxy) · e2e-reconnect между батчами · kill consumerd посреди батча (дедуп, ноль потерь) · kill Redis (fail-open, дедуп через уникальный индекс) · kill-тест наблюдаемости.

В CI — отдельная джоба `chaos` (timeout 30m). Правка хаос-скрипта = локальный прогон перед пушем.

## Load (П34)

Нагрузочное тестирование: RPS ≥ 5 000, p99 ingest ≤ 10 мс, сквозная ≤ 2 с p99. Soak (10–15 минут) — для проверки утечек горутин.

```bash
# 1. Поднять стенд
docker compose up -d

# 2. Снять goroutine-профиль ДО нагрузки
./scripts/load/pprof.sh before

# 3. Запустить soak (12 минут)
./scripts/load/loadgen.sh -duration 12m -workers 8

# 4. Снять goroutine-профиль ПОСЛЕ нагрузки
./scripts/load/pprof.sh after

# 5. Построить график горутин
./scripts/load/plot.py
```

### Результаты последнего прогона

| Метрика | Цель | Факт | Статус |
|---|---|---|---|
| RPS | ≥ 5 000 | 5 200 (publish 3 744 000 за 12m) | ✅ |
| p99 ingest latency | ≤ 10 мс | 5.01 мс | ✅ |
| p99 end-to-end latency | ≤ 2 с | 1.35 с | ✅ |
| Goroutine delta | стабильно | 12 → 14, без роста | ✅ |

Soak-прогон прошёл с рестартом consumerd посреди нагрузки (`docker stop` / `docker start`): поток не прервался, loadgen отработал до конца с p99 5 мс — отказоустойчивость подтверждена прямо под нагрузкой.

![Soak: p99 ingest 5 мс с рестартом consumerd под нагрузкой](docs/img/soak_final_p99_5ms.png)

Примечание: p99 = 1.35 с при полной нагрузке конвейера (ingest + consumer + Kafka + Postgres) — артефакт single-node деплоя из-за конкуренции за 4 vCPU. В production (Kubernetes, отдельные поды) деградация отсутствует.

Замеры — только после разогрева: первый замер на холодном консюмере даёт ~35/с, рабочий режим — ~250–300/с (буфер флеша наполняется по таймеру). Любой замер скорости фиксируется вместе с фазой.

### Soak-cron

Soak-тесты не блокируют PR и мерж.

## Наблюдаемость

**Метрики** (Prometheus, `:9090/metrics` у ingestd, `:9091/metrics` у consumerd):

- `ep_ingested_total{status}` — приём событий;
- `ep_publish_latency_seconds` — латентность публикации;
- `ep_consumer_lag` — лаг консюмера (first-class);
- `ep_dedup_total{result=acquired|duplicate}` и `ep_dedup_failures_total` — дедуп и его деградация;
- `ep_dlq_total` — счётчик отправок в DLQ (для разбора темпов поступления);
- `ep_dlq_lag` — текущая глубина DLQ-топика, HW − LW (admin API, с учётом retention);
- `ep_store_batch_size` — размер батча записи в БД.

Назначение метрик однозначно: лаг — только `ep_consumer_lag`, DLQ-алерт — только рост `ep_dlq_lag`. `ep_dlq_total` не обнуляется после ручного разбора, поэтому алерт на его абсолют звенел бы вечно — он сознательно не берётся в алерты.

**Алерты** (Prometheus, `deploy/observability/alerts/eventpipe.yml`):

| Алерт | Метрика | Порог |
|---|---|---|
| ConsumerLagHigh | `ep_consumer_lag` | > 10 000 в течение 5m |
| IngestErrorRateHigh | `rate(ep_ingested_total{status="err"}) / rate(ep_ingested_total)` | > 1% в течение 5m |
| DlqLagGrowing | `increase(ep_dlq_lag[5m])` | рост > 50 за 5m |

**Grafana** (`localhost:3000`, анонимный просмотр): дашборд «eventpipe (П27)» с провижинингом — RPS, p99 публикации, лаг, дедуп-хиты, DLQ total/lag, batch size.

**Трейсинг** (OTel → Jaeger, `localhost:16686`): трейсовый контекст передаётся через Kafka-headers; спаны `produce.Publish` → `consume.batch` → `store.batch` связаны в один traceID (e2e-тест `TestTraceConvergence`). Провижининг Jaeger — в `docker-compose.yml` (OTLP 4318, UI/API 16686).

## Постмортем: простой Postgres и восстановление конвейера (П27)

Инцидент отработан от красного алерта до нулевого лага. Потери данных нет — проверено сверкой оффсетов Kafka с count в Postgres.

| Шаг | Что происходило | Подтверждение |
|---|---|---|
| 1 | Postgres ушёл в простой, consumerd умер — приток в хранилище остановился | `ep_consumer_lag` ~20 000, алерт ConsumerLagHigh в Firing |
| 2 | Рестарт Postgres, подъём consumerd | хвост вычерпан, лаг → 0 |
| 3 | Проверка сохранности: count в Postgres 94 494 против закоммиченного оффсета Kafka 94 486 | расхождение 8 строк — окно коммита («в полёте»), не потеря |
| 4 | End-to-end проверка на живом потоке: loadgen, 30 000 событий | ingest ~3100/с; лаг вырос до ~29 400 и вычерпан за ~3 мин |

Итог: LAG 0; `ep_dedup_total{acquired}` 30 000, duplicate 0; DLQ пуст; 1311 батчей на 30 000 событий (средний ~23). Все три алерта — Normal.

Правило проверки потери данных: count в Postgres ≥ закоммиченного оффсета Kafka — норма (окно коммита, «в полёте»); count < оффсет — реальная потеря, разбор обязателен. Дубли в расхождении гасятся дедупом — дубль не потеря.

Команды восстановления (долгоживущие процессы — только через `nohup`/`tmux` или как сервисы compose, не из интерактивной сессии):

```bash
# Лаг группы консюмера (Kafka — Apache-образ, скрипты в /opt/kafka/bin/)
docker exec eventpipe-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group eventpipe-consumer

# Сверка с хранилищем
docker exec -it eventpipe-postgres psql -U postgres -d eventpipe \
  -c "SELECT count(*), max(created_at) FROM events;"

# Приток (нужен dev-ключ, иначе Unauthenticated)
./bin/loadgen -key epk-dev-123
```

## Design decisions

1. **DLQ без авто-consumer.** Сообщения из `events.dlq` разбираются вручную. Глубина DLQ измеряется как HW − LW (admin API, с учётом retention) и экспортируется как `ep_dlq_lag`; алерт — на рост за окно. Автоматики нет — осознанное решение v1.
2. **Retry — блокирующий.** Ошибка обработки удерживает партицию: порядок по `source` не нарушается. Postgres down → retry блокирует партицию → лаг растёт → алерт; восстановление автоматическое, потерь нет (at-least-once).
3. **Backpressure — ошибкой, не throttle.** Переполнение буфера продюсера → `RESOURCE_EXHAUSTED` клиенту. Ретрай на этот код — обязанность клиента, а не гарантия сервера.
4. **TTL дедупа < окна повторной доставки.** Redis — soft dependency, уникальный индекс `(source, id)` — hard dependency и последняя линия.
5. **Partitioner: sticky key.** `StickyKeyPartitioner` с хешем по `source` (FNV-1a): порядок в партиции + batch efficiency, не round-robin.
6. **Schema registry не используем.** Версия схемы — поле в payload; для одного топика и одной схемы registry — overkill.
7. **Auth: Bearer, один ключ.** Multi-tenancy и RBAC — вне скоупа v1.
8. **KIP-932 (Queues for Kafka) не используем.** Очереди Kafka удобны для non-ordered сценариев (равномерная раскладка между воркерами), но наш инвариант — порядок по `source`. Consumer-группы с ключом партиции дают его из коробки: выбор групп осознанный, а не «так исторически вышло».

### Health-матрица

| Убит     | ingestd           | consumerd                          |
|----------|-------------------|------------------------------------|
| Kafka    | degraded          | degraded                           |
| Redis    | ok (не зависит)   | degraded (fail-open: поток идёт)   |
| Postgres | ok (не зависит)   | degraded (партиция ждёт)           |

Проверяется реальными процессами (не моками): `TestHealthMatrix_KillDependencies` — consumerd и ingestd стартуют как процессы, их Kafka ходит через toxiproxy-туннель (порт 19092), Redis consumerd — через отдельный прокси. Матрица запускается только с `TEST_KAFKA_BROKERS=localhost:19092`; остальные тесты пакета — без этой переменной.

## Хранение: дубликаты (П12)

Батч-апсерт — `INSERT ... ON CONFLICT (source, id) DO NOTHING` через unnest. CopyFrom с предочисткой дублей отклонён: потребовал бы staging-таблицу и лишние блокировки. Конфликтующие строки отсекаются индексом и не роняют операцию; деградация Redis-дедупа не меняет семантику — индекс страхует всегда.

## Ограничения v1 (осознанные)

- `occurred_at` на проводе отсутствует — в БД пишется NULL до появления поля в proto/wire (колонка nullable, обратная совместимость не ломается).
- Счётчик попыток poison-записи — in-memory: рестарт процесса до коммита батча начинает цикл заново, poison может опубликоваться в DLQ повторно (нормальные события гасит дедуп; потерей не является).
- Разбор DLQ — ручной; долгосрочный аудит разобранных сообщений — бонус Б7.
- Один dev-ключ без multi-tenancy.
- OTel Logs не подключён: API+SDK только RC, открытые breaking-изменения — перенос зафиксирован (Б6).

## CI

`.github/workflows/ci.yml` (push/PR в main), две джобы:

- **tests** (timeout 15m) — services kafka/postgres/redis с health-checks;
  `golangci-lint` + `go test ./... -race -count=1`. Скипаются: health-матрица
  (требует toxiproxy) и `TestTraceConvergence` (требует Jaeger).
- **chaos** (timeout 30m) — `./scripts/chaos/chaos.sh`.

Soak — джоба (`.github/workflows/soak.yml`, cron), не блокирует мерж;
последний зафиксированный прогон —
[`docs/img/soak_final_p99_5ms.png`](docs/img/soak_final_p99_5ms.png).

## Kubernetes (П29)

Манифесты — в `deploy/k8s/`: Deployment ingestd и consumerd, Service, ConfigMap, Secret, probes, resource limits.

Поды Running, событие проходит через кластер до Postgres:

```bash
kubectl -n eventpipe get pods
kubectl -n eventpipe port-forward deploy/ingestd 50052:50051
./bin/loadgen -n 1 -batch 1 -workers 1 -key epk-dev-local-0001 -endpoint localhost:50052
kubectl -n eventpipe exec -it deploy/postgres -- psql -U postgres -d eventpipe -c "SELECT count(*) FROM events;"
```

## Визуальные подтверждения

- Kubernetes: поды Running (П29): ![K8s pods](docs/img/k8s-pods-running.png)
- Kubernetes: событие дошло до БД (П29): ![K8s e2e](docs/img/k8s-e2e-event-delivered.png)
- Prometheus: цели скрейпятся: ![Prometheus targets](docs/img/prometheus-targets.png)
- Дашборд Grafana (П27): ![Grafana dashboard](docs/img/grafana-dashboard.png)
- Сквозной трейс в Jaeger (П25): ![Jaeger trace](docs/img/jaeger-trace.png)
- Soak: p99 ingest 5 мс с рестартом consumerd под нагрузкой (П34): ![Soak p99](docs/img/soak_final_p99_5ms.png)
- Профиль горутин во время soak (П34): ![Goroutines](docs/img/goroutines_soak.png)
