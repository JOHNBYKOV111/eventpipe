# AGENTS.md — правила проекта eventpipe

Обязательны для всех агентов и людей. Нарушение = незакрытый пункт.

1. **Real-only.** Моки, fakes, stubs запрещены нигде. Каждый тест — против
   реального Kafka, Redis, Postgres и реального кода.
2. **Расщепление.** Чистая логика — юнит-тестами против реального кода;
   швы — интеграционными тестами против стенда. Смешанный метод →
   рефакторим, а не подменяем.
3. **Изоляция.** Каждая тест-сессия создаёт свои топик/группу/схему
   с уникальным run ID и чистит за собой. Тесты параллельны.
4. **Отказы — только реальные:** kill контейнеров, toxiproxy,
   ядовитые события.
5. **Время — реальное.** Паузы из тестового конфига в миллисекундах,
   таймеры настоящие. С Go 1.28 — testing/synctest для чистой таймерной
   логики (это управление временем, а не подмена системы).
6. **Асинхронные проверки** — polling с дедлайном, не мгновенные
   предположения.
7. **Fake без real-дубля = незакрытый пункт** (страховка от регресса
   в дисциплину).
8. **Граница synctest:** synctest покрывает горутины, таймеры и каналы
   внутри synctest.Run — но не сеть. Проверки таймаутов, дедлайнов и
   backoff-пауз могут идти на виртуальных часах; любой сценарий с сетевым
   вызовом (Kafka, Redis, Postgres) — только real-only с короткими
   интервалами из тест-конфига.
9. **Конкурентность.** Каждая горутина владеет своим контекстом, отмена —
   только через ctx. Shared state по приоритету: sync/atomic для счётчиков
   и hot path; каналы — для передачи владения данными; мьютекс — только
   там, где измерено, что он не бутылочное горлышко (hot path ingest —
   5 000 RPS — мьютексы не трогаем без бенчмарка). `-race` — на каждом
   прогоне тестов.
10. **errgroup-дисциплина.** errgroup.WithContext — для жизненного цикла
    и сбора ошибок горутин; errgroup.SetLimit(n) — только там, где нужен
    реальный лимит параллелизма. Не смешивать: лимит на партиции
    консьюмера не ставим.

## Версия Go

Разрабатываем на Go 1.27; после выхода Go 1.28 (февраль 2027) — миграция
отдельным PR (переписывания не требуется), включаем новые vet-анализаторы
(scannererr) в CI. Фиксируется в П36.

## Константы v1

grpc_port: 50051 · metrics_port: 9090 · topic events: 6 партиций.
Формула глубины DLQ: HW − LW. Формулировка DLQ: «осознанное решение v1».

## Инвариант конфига

`TestExampleYAMLMatchesDefaults` (internal/config): `configs/config.example.yaml`
обязан совпадать с дефолтами кода (dev_key пуст — fail-fast по П3, brokers
`localhost:9092`, acks `all`, idempotent `true`, postgres DSN — кластерный
адрес K8s-деплоя). Локальные значения (29092, 55432, 56379, dev-ключ) живут
только в `configs/config.local.yaml` (не тестируется этим инвариантом).
Правка example под локальный запуск = красный CI; локальные переопределения —
в local-файл.

## П10 — pgx: четыре жёстких правила (закрыт)

- Только native API pgxpool.Pool / pgx.Tx — database/sql не вводится нигде.
  Проверка: `grep -r "database/sql" internal/store/` — пусто.
- Миграции — internal/store/migrations/ через golang-migrate с драйвером
  database/pgx/v5 (иначе migrate утаскивает database/sql + lib/pq).
- DSN в двух видах: `postgres://` → pgxpool.New; `pgx5://` → migrate
  (конвертация в драйвер migrate, не в New).
- Тесты — против реального Postgres стенда, изоляция схемой с run ID.
  Тест миграций первым: идемпотентность — применяются дважды подряд
  без ошибки.

## П12 — батч-апсерт: INSERT ... ON CONFLICT (закрыт)

- Решение: `INSERT ... ON CONFLICT (source, id) DO NOTHING` через unnest
  (internal/store/repo/batch.go). CopyFrom с предочисткой отклонён —
  потребовал бы staging-таблицу и лишний уровень сложности.
- Дубликаты отсекаются ON CONFLICT и не роняют операцию. Семантика
  дубликатов зафиксирована в README (Design decisions).
- Тесты против реального Postgres: 500 → 500 строк; повтор тех же →
  0 новых; 499 старых + 1 новый → ровно 1; параллельные апсерты
  одинаковых батчей под -race → суммарно ровно 500.

## П13 — KIP-848: конфиг franz-go (фиксация неполная — TODO)

- План требовал зафиксировать результат проверки параметра
  next-generation protocol по актуальному README franz-go — результат
  в AGENTS.md не записан. TODO: вытащить точное имя параметра/балансера
  из кода (cmd/consumerd, internal/consume, testkit) и дописать здесь.
- Модель конкурентности (правила 9–10) — как в плане: одна горутина
  на партицию в assignment, число воркеров динамическое при rebalance,
  errgroup только WithContext, отмена через общий ctx, коммитер офсетов —
  отдельная задача.

## П14 — e2e-конвейер (закрыт)

- **Wire-формат событий — JSON-обёртка** (produce.eventsJSON):
  `{"id","type","payload","metadata"}`. Consume декодирует `json.Unmarshal`
  в `wireEvent`; proto v1 не меняется (двойное декодирование и перенос
  source в proto отклонены).
- **Source — ключ партиции**: produce кладёт `Key=[]byte(source)`; consume
  извлекает source из `r.Key`. Пустой ключ — poison (fail-closed, как в
  produce). Заголовок `event_id` для decode не обязателен: id берётся из
  JSON.
- **occurred_at на проводе отсутствует (ограничение v1)**: в БД пишется
  NULL до появления поля в proto/wire. Обратная совместимость не ломается
  (колонка nullable).
- **Обработчик consume — `[]Consumed{Source string; Event *eventpipev1.Event}`**;
  шов к хранилищу — `StoreBatcher` (удовлетворяется `repo.NewBatcher` без
  адаптеров); валидация не дублируется — только в `repo.UpsertEvents`.
- **consumerd**: миграции + пул до старта консюмера (fail-fast);
  `CommitOnClose=true` — финальный коммит при чистой остановке.
- **Изоляция тестов**: e2e — `TestConsumePipeline_E2E` (10 событий →
  polling БД с дедлайном 2s, совпадение 1:1; дедлайн поднят до 30s в П17);
  процессный — `TestConsumerd_ConsumeToPostgres` (реальный бинарник,
  env-изоляция `EVENTPIPE_*`, дедлайн 30s, чистый SIGTERM). Процессному
  тесту нужны ОБА DSN (`EVENTPIPE_POSTGRES_DSN` и
  `EVENTPIPE_POSTGRES_MIGRATE_DSN`) — без migrate-DSN миграции уходят в
  public. В тестовых публикациях id событий генерируются от того же
  run ID, по которому polling ищет в БД — разнобой таймстампов даёт
  ложные нули.
- **Smoke-скрипт**: `scripts/dev/e2e_smoke.sh` — 10 событий grpcurl →
  psql polling 2s.

## П15 — партиционирование и рестарт консьюмера на e2e (закрыт)

- Produce кладёт source ключом записи; партиционер — единая точка правды
  в `produce.KafkaPartitioner()` (`StickyKeyPartitioner(kgo.KafkaHasher(sourceHash))`,
  FNV-1a — тот же хеш, что и в юнит-партиционере `SourcePartitioner`);
  продюсер подключает его через `kgo.RecordPartitioner`.
- e2e/partition_restart_test.go: (1) каждый source — ровно в одной партиции
  на реальном проводе; (2) рестарт консьюмера той же группы после
  `CommitOnClose` добирает вторую порцию без потерь и дублей
  (ElementsMatch 1:1).
- testkit.CreateTopic параметризован: `(ctx, t, brokers, topic, partitions)`.
  1 — по умолчанию (дешевле для контроллера под параллельным прогоном),
  6 — в тестах партиционирования. Ожидание метаданных топика — 30s
  (10s не хватает под полным параллельным прогоном).
- SIGTERM-тесты cmd/* запускают процесс с env-изоляцией изолированного
  Postgres (`EVENTPIPE_POSTGRES_DSN`/`EVENTPIPE_POSTGRES_MIGRATE_DSN` из
  testkit) — без них процесс мигрирует по дев-дефолту (55432) и в CI
  падает с exit 1 до сигнала.

## П16 — дедупликация через Redis SET NX EX (закрыт)

- internal/dedup: `Acquire(ctx, key)` — SET NX EX: первый вызов →
  acquired, повтор до истечения TTL → duplicate, истёкший TTL → снова
  acquired. TTL <= 0 запрещён (`ErrInvalidTTL`): «вечный ключ» ломает
  повторную обработку после сбоя.
- Три ветки проверены на реальном Redis (go-redis v9), TTL 100 мс из
  тестового конфига, истечение — поллинг с дедлайном (не sleep'ы), плюс
  нижняя граница: ключ не освободился раньше TTL.
- testkit/redis.go: `TEST_REDIS_ADDR` / `EVENTPIPE_REDIS_ADDR` /
  `REDIS_ADDR` → fallback `localhost:6379`, ping fail-fast; свой
  дев-Redis — `eventpipe-redis` на 6380 (`scripts/dev/up.sh`), в CI —
  redis-сервис на 6379. Ключи — чужие стенды не используем.
- Ключ дедупа формирует вызывающий (префикс — забота интеграции); клиент
  Redis принадлежит владельцу (testkit/main), `Dedup` им только пользуется.

## П17 — дедуп в конвейере + fail-open (закрыт)

- **Семантика fail-open (осознанное решение v1):** Redis — оптимизация,
  Postgres — истина. Недоступный Redis НЕ блокирует поток: событие идёт
  в БД, дубли ловит уникальный индекс (source,id), деградация видна в
  метриках. Флаг `fail_open` в конфиге не нужен — это единственная
  семантика v1.
- Фильтр: `consume.NewDedupFilter(d, metrics, next)` — acquired → next;
  duplicate → отброс до БД (next не вызывается с пустым батчем); ошибка
  Redis → fail-open (метрика + проход события).
- **Ключ дедупа — формат `"<source>/<id>"`**: зафиксирован (id не содержит
  '/', source — ключ партиции, не пустой после П14). Смена формата =
  миграция живых ключей.
- **Компенсация**: acquired-ключ ставится ДО записи. Ошибка next-хендлера
  → `dedup.Release` (DEL) всех ключей батча через `context.WithoutCancel` —
  иначе повторная доставка потеряла бы события за живым ключом. Ошибки
  DEL присоединяются через errors.Join.
- **Таймауты redis-клиента (dial/read/write 3s) обязательны**: без них
  SetNX в чёрной дыре висел бы бесконечно — нарушение fail-open.
- **Ping Redis на старте consumerd — НЕ fail-fast** (Warn + работа в
  деградации). Отличие от Postgres сознательно: Postgres — истина
  конвейера, Redis — ускоритель.
- Метрики (шов `consume.DedupMetrics`, реализация `obs/metrics.DedupCounter`
  на sync/atomic): `ep_dedup_total{result=acquired|duplicate}` и
  `ep_dedup_failures_total` (деградация). consumerd отдаёт их на /metrics;
  bind-ошибка metrics — Warn, не фатал (наблюдаемость, а не путь данных).
- Тесты против реального отказа: dial refused `127.0.0.1:1` (deadRedis) —
  реальный сетевой отказ, не мок; kill-тест — `testkit.RedisProxy`
  (TCP-туннель с Kill/Reopen на том же адресе, чтобы живой клиент
  переподключился сам). Docker из тестов в CI недоступен — туннель вместо
  docker stop; локально — `scripts/chaos/kill_redis.sh`.
- Инвариант kill-теста: «в БД ровно одна строка» на каждом этапе (обычный
  путь, Redis мёртв, Redis вернулся); деградация проверяется метрикой,
  а не БД.
- **Правило узких дедлайнов (дополнение к П15)**: дедлайн теста должен
  переживать полный параллельный прогон `./... -race`. e2e
  `pipelineDeadline` 2s → 30s (флейк: rebalance KIP-848 в разогретом
  Kafka не успевает за 2s). DoD проверяется фактом доставки + логом
  фактического времени.

## П18 — ретраи: экспоненциальный backoff + джиттер (закрыт)

- **Единый API** (П5-Backoff/Policy.Do удалены, замена без сохранения
  обратной совместимости): `retry.Policy{Attempts, InitialBackoff,
  MaxBackoff, Jitter}` — чистая формула `NextBackoff(attempt)`; оболочка
  `Run(ctx, op, retriable)` — реальные паузы и отмена. produce задаёт
  только константы политики (5 попыток, база 200ms, потолок 5s, джиттер
  ±30%) и сетевой классификатор `isNetRetriable`.
- **Расщепление**: формула — юнит с детерминированным джиттером
  (`NewPolicyWithRand` + фиксированный сид: две политики с тем же сидом
  дают идентичные последовательности пауз — точная сверка замеров с
  формулой); оболочка — интеграционный тест против реальной сети.
- **Замеры против реального отказа**: рвущийся TCP-туннель (класс
  toxiproxy) между оп-клиентом и upstream; попытки — реальные
  dial/write/read; паузы между попытками — замер start[i+1]−end[i],
  сверяется с NextBackoff: нижняя граница жёсткая (таймер не раньше
  дедлайна), верхняя — допуск 50ms на -race/планировщик.
- **Правило замеров с джиттером**: нижняя граница elapsed — сумма
  expected по той же формуле с тем же сидом, а не без-джиттерные
  константы (джиттер ужимает паузы вниз до 0.7x — константная граница
  даёт ложный фейл; было поймано на практике).
- **Семантика перенесена из П5 1:1**: сырые ошибки контекста (не ретраются
  никогда, даже вопреки классификатору); джиттер капается потолком Max;
  nil-классификатор — ретраится всё; исчерпание — wrapped «исчерпаны
  попытки (N)» с исходной ошибкой в цепочке (errors.Is проходит).
- **Потокобезопасность (правило 9)**: джиттер по умолчанию — пакетный
  `rand.Float64()` (thread-safe); личный `*rand.Rand` на продюсер — убран
  (конкурентные публикации под -race гонялись за ним). Инъекция сида —
  только для тестов; gosec G404 помечен nolint (не секреты — разбивка стада).
- **Synctest** (Go 1.28, П36): тесты «горутина сделала N ретраев и
  завершилась» / «не утекла после отмены ctx» сейчас — на реальных
  коротких интервалах (10–200ms) с polling по дедлайну; при миграции
  на 1.28 дедлайны заменяются виртуальными часами (реальный код
  ретраев не меняется).
- Пакет `retry` — «тестовые» хелперы goroutine-тестов (runInGoroutine,
  waitResult) живут в тестовых файлах, не в продакшн-коде.

## П19 — DLQ: ядовитые записи в events.dlq (закрыт)

- **Путь poison**: нормальные события батча — в handler немедленно;
  не декодируемая запись ретраится ределивери (каждая повторная
  обработка записи — попытка) до `dlq.max_retries`, после — публикация
  в `events.dlq` с заголовками-причинами. Батч не коммитится, пока не
  разрешены ВСЕ его poison-записи: рестарт перечитает батч целиком
  (дедуп П17 гасит повторы нормальных).
- `internal/consume/dlq.go`: `PoisonQueue` (fail-closed: max_retries >= 1
  и писатель обязательны), in-memory счётчик по адресу записи
  (topic/partition/offset), `OnPoison` — ределивери-семантика: попытка
  ниже порога → ретрай; отказ писателя — ошибка наверх, счётчик не
  забывается; успешная публикация → forget. `DLQCause` + машинные коды
  причин (константы DLQReason*): `unknown_schema_version`,
  `decode_failed`, `empty_partition_key`. Интерфейс `DLQWriter` — шов к
  produce; consume импортирует produce только через интерфейс, цикла нет.
- `internal/produce/dlq_writer.go`: реализация писателя — синхронный
  `ProduceSync`; заголовки `dlq_reason`, `dlq_source`, `dlq_error`,
  `dlq_attempts`, `dlq_orig_topic`, `dlq_partition`, `dlq_offset`;
  ключ DLQ-записи — source (партиционирование сохраняется). Ретраи
  публикации НЕ в писателе — у produce есть политика П18. В
  cmd/consumerd (v1) писатель собирается на отдельном kgo-клиенте
  (fail-fast на старте, независимый lifecycle от консюмера).
- `internal/consume/consumer.go`: `Options.Poison` (nil → прежнее
  поведение П14: skip + счётчик, совместимость старых конфигураций);
  `Options.PoisonRetry` обязательна вместе с Poison (fail-closed в
  validate) — паузы `NextBackoff(attempt)` политики П18; отмена ctx в
  паузе — возврат ctx.Err(), батч остаётся некоммиченным (не тихая
  потеря). `decodeRecord`: пустой ключ — `ErrEmptyKey`; версионный gate
  `metadata.schema_version` — «1» или отсутствует (записи П14
  совместимы); **schema_version в wire-JSON — строкой**:
  `json.Unmarshal` в `map[string]string` падает на числе ДО gate —
  классификация ушла бы в `decode_failed` вместо `unknown_schema_version`
  (поймано DoD-тестом).
- `internal/consume/service.go`: `ClassifyDecodeError` — единственная
  точка классификации причин DLQ. `PoisonFilter` не введён (YAGNI —
  слой без логики).
- **Конфиг**: `dlq.topic` (дефолт `events.dlq`), `dlq.max_retries`
  (дефолт 3, >= 1); `retry.jitter` (дефолт 0.3, [0;1)). Топики
  `events` и `events.dlq` (по 6 партиций) — инфраструктура: консюмер
  DLQ-топик не создаёт.
- **Тесты (real-only)**: `poison_test.go` — ретрай до порога (DLQ пуста),
  публикация на пороге с честным счётчиком попыток, независимость
  параллельных poison'ов (-race), DoD «1 poison + 1 normal» против
  реального пути consume.New → runWorker → poisonToDLQ (handler —
  коллектор вместо БД: путь store доказан П14); `produce/dlq_writer_test.go`
  — roundtrip заголовков 1:1, fail-closed-инварианты до публикации.
- **Транзиентные ошибки фетча** (клиентский уровень Topic="",
  UNKNOWN_TOPIC_OR_PARTITION после CreateTopic — метаданные разъезжаются)
  фильтруются в читателях тестов (строковый фильтр по имени кода; тип
  `kerr.KError` в версии franz-go проекта не экспортируется). Всё прочее
  (corrupt record и т.п.) — реальный отказ: fail.
- **Осознанные ограничения v1 (зафиксированы в dlq.go)**: счётчик попыток
  in-memory — рестарт процесса до коммита батча начинает цикл заново,
  poison может опубликоваться в DLQ повторно (at-least-once: нормальные
  события гасит дедуп П17, потерей не является); mark-sent/персистентный
  счётчик — не v1. Глубина DLQ — метрика `ep_dlq_lag` (П24). Разбор DLQ —
  ручной, автоматического consumer'а нет (README, Design decisions).

## П20 — семантика коммитов: kill посреди батча (закрыт)

- **Периодический коммитер** включается секцией `kafka.consumer`
  (`commit_interval`, дефолт 1s, 0 — без периодического коммита,
  отрицательный — ошибка конфига): окно повторной доставки после
  внезапной смерти ограничено интервалом. `internal/consume/consumer.go`
  правок не потребовал: `commitLoop`/`Commit` были реализованы в П13 —
  П20 лишь включил их в конфигурации (cmd/consumerd/main.go).
- **DoD kill-теста** (cmd/consumerd/kill_batch_test.go): SIGKILL реального
  consumerd между записью батча в БД и коммитом офсетов → рестарт той же
  группы → повторная доставка → дедуп отсекает: в БД ровно N строк,
  ep_dedup_total{result="duplicate"} == N, count не растёт в окне
  quietWindow. Три уровня защиты: rebalance (KIP-848, П13/П15), kill
  (П20), дедуп (П17) — ключевой тест идемпотентности проекта.
- **Детерминизм kill-окна**: EVENTPIPE_KAFKA_CONSUMER_COMMIT_INTERVAL=60s
  — коммитер первого процесса не тикнет никогда; офсеты группы
  гарантированно не закоммичены → рестарт перечитывает батч с AtStart.
  Без гонок и пауз-предположений.
- **Физика ределивери после SIGKILL**: LeaveGroup не отправляется,
  мёртвый member сидит в группе до session timeout (~45s по умолчанию),
  партиция назначается рестарту только после его исключения. Дедлайн
  ределивери обязан покрывать session timeout: redeliveryDeadline=90s
  (deliveryDeadline 30s — ложный фейл, поймано фактическим прогоном:
  duplicate 0 за 30s при живом конвейере).
- **Место теста — cmd/consumerd (пакет main_test)**: процессная
  инфраструктура П14 (buildBinary/startProcess/procLog/...) переиспользуется
  без дублей; процессный kill-тест в internal/consume не переносить —
  main_test-хелперы из другого каталога недоступны.

## П21 — graceful shutdown (закрыт)

- `kafka.consumer.shutdown_timeout` (env `SHUTDOWN_TIMEOUT`): лимит дожима
  in-flight батчей после SIGTERM; дефолт 2s; 0 — без дожима;
  отрицательный — ошибка конфига (валидация).
- Порядок выключения: in-flight → коммит офсетов (`CommitOnClose`, П14)
  → закрытие pgxpool → flush продюсера.
- Сценарий «медленный обработчик + SIGTERM»: обработка, не уложившаяся
  в таймаут, завершается по ctx и логируется — не висит молча.
- Доказательства: `TestShutdown_NoGoroutineLeaks` (ноль посторонних
  горутин после shutdown), ноль потерь/дублей, exit 0.

## Части 1/2/4 — итоги (закрыто)

- **П0**: каркас (go.mod, cmd/*, internal/config, Makefile, .golangci.yml,
  Dockerfile multi-stage → scratch, CI с сервисами, toxiproxy в компоузе
  по профилю chaos). Smoke-конфига живёт как инвариант
  `TestExampleYAMLMatchesDefaults` (см. «Инвариант конфига»).
- **П1–П3**: proto v1 + кодогенерация в internal/eventpipev1; валидатор
  по фикстурам testdata (пустой id/type, payload > 64 КБ, битый JSON);
  gRPC-сервер с интерсепторами recover + request-id; auth-интерсептор
  Bearer (без ключа → UNAUTHENTICATED; dev-ключ fail-fast — см.
  инвариант конфига).
- **П4/П6/П7**: franz-go продюсер acks=all + idempotent; PublishBatch
  до 100 с per-index статусами и реальным backpressure (переполнение
  буфера → RESOURCE_EXHAUSTED, не hang); партиционер — StickyKeyPartitioner,
  единая точка правды (см. П15).
- **П8**: ep_ingested_total{status} на sync/atomic; health с реальным
  ping до Kafka; kill-тесты — фундамент матрицы П26.
- **П11**: таблица events, уникальный индекс (source, id), сверка схемы
  через information_schema реальной БД.
- **П28**: docker-compose финал — healthchecks, depends_on
  service_healthy, стенд с нуля без ручных шагов (скрин в README).
- **П29**: deploy/k8s/ — Deployment ingestd + consumerd, Service,
  ConfigMap, Secret, probes, resource limits (проверь фактический состав
  манифестов перед пушем).
- **П30**: lint 0 issues, vet, govulncheck; quickstart ≤ 3 команд.
- **П32**: fuzz декодирования payload (go test -fuzz), семена — poison
  из П19 (подтверди, что fuzz-прогон закрыт фактическим прогоном).

## П25 — OTel-трейсинг (закрыт)

- **Связка через Kafka-headers**: PublishBatch публикует все события батча в
  одном контексте → один traceparent в headers каждой записи (produce
  кладёт `traceparent` рядом с `event_id`). consume.batch восстанавливает
  контекст из headers первой записи батча (v1-решение: все события одного
  publish-запроса — один трейс); store.batch вкладывается в consume.batch
  (обёртка store-хендлера cmd/consumerd).
- **Спаны**: `produce.Publish` (event_id, source, messaging.*),
  `consume.batch` (events.count), `store.batch` (events.count,
  event.ids). Ошибки — span.SetStatus(codes.Error, ...).
- **Провайдер** (internal/obs/tracing): Setup — otlptracehttp
  (OTEL_EXPORTER_OTLP_ENDPOINT, дефолт localhost:4318, insecure,
  resource ServiceName/Version), Batcher, W3C propagator
  (TraceContext+Baggage), otel.SetTracerProvider глобально; Shutdown —
  flush экспортёра, defer последним в run() cmd/{ingestd,consumerd}.
- **OTel Logs — Б6 (критерий не выполнен, проверен фактом)**: godoc
  otel/log чистый, но в актуальных релизах открытые breaking-изменения
  (тел/атрибутов на attribute.Value/KeyValue — затронуты otel/log,
  logtest, sdk/log), API+SDK только RC (v1.47.0-rc.1), стабильных
  гарантий v1 нет. Перенос зафиксирован.
- **Ограничение v1**: poison-путь — «вылечившаяся» запись после успешного
  повторного декода (Handler(ctx, []Consumed{ev}) внутри poisonToDLQ)
  остаётся вне трейсового контекста: её спаны не связаны с трейсом
  батча. Нормальный путь и DLQ-отказ — в контексте.
- **e2e**: TestTraceConvergence (real-only): publish → consume → store
  против реального стенда; реальный Jaeger all-in-one в
  docker-compose.yml (OTLP 4318, UI/API 16686); polling GET /api/traces
  → трейс с тремя спанами (produce.Publish, consume.batch, store.batch)
  найден — спаны связаны в один traceID.

## П26 — health-матрица зависимостей (закрыт)

- Сценарий: `TestHealthMatrix_KillDependencies`
  (cmd/consumerd/health_matrix_test.go). consumerd и ingestd стартуют
  реальными процессами; Kafka обоих — через toxiproxy-туннель
  (порт 19092), Redis consumerd — через отдельный прокси.
- Матрица: базлайн — 200/200; kill Redis — consumerd 503 degraded (redis),
  ingestd 200 ok (не зависит от Redis); cut Kafka-туннель — оба 503
  degraded (kafka); restore — 200 в обе стороны.
- Запуск матрицы изолирован: только с `TEST_KAFKA_BROKERS=localhost:19092`;
  остальные тесты пакета — без этой переменной (fallback — дев-стенд
  localhost:9092; порт 19092 существует только внутри матричного теста).
- В CI (джоба unit) матрица скипается — требует toxiproxy.
- Порты метрик: ingestd — 9090 (дефолт), consumerd — `METRICS_PORT=9091`
  (конфиг один на оба процесса, env перекрывает только его); Prometheus
  скрейпит оба. Таблица матрицы и алерты — в README (Design decisions).

## П27 — наблюдаемость и постмортем инцидента (закрыт)

- **Назначение метрик однозначно** (правило для всех алертов): лаг —
  только `ep_consumer_lag`, DLQ-алерт — только рост `ep_dlq_lag`.
  `ep_dlq_total` в алерты не берётся: он не обнуляется после ручного
  разбора, алерт на абсолют звенел бы вечно. Новые алерты — по той же
  схеме (см. README, П27).
- **Проверка потери данных при инцидентах**: сверка count в Postgres с
  закоммиченным оффсетом Kafka. count ≥ оффсет — норма (окно коммита,
  «в полёте»); count < оффсет — реальная потеря, разбор обязательен.
  Дубли в расхождении гасятся дедупом (П17) — дубль не потеря.
- **Замеры производительности — только после разогрева**: первый замер
  на холодном консюмере дал ~35/с, рабочий режим — ~250–300/с
  (буфер флеша наполняется по таймеру). Любой замер скорости в
  постмортемах и бенчмарках фиксировать вместе с фазой (холодный/
  разогретый) — иначе число в README вводит в заблуждение.
- **Долгоживущие процессы — не из интерактивной сессии**: ingestd/
  consumerd/loadgen, запущенные голой командой в терминале, гибнут
  вместе с сессией (инцидент П27: consumerd умер вместе с терминалом
  при простое Postgres). Поднимать через `nohup`/`tmux` или как
  сервисы compose; в командах восстановления README — только такой
  способ запуска.
- **loadgen требует dev-ключ**: без `-key` ingestd отвечает
  Unauthenticated. Ключ берётся из конфига (dev: `epk-dev-123`,
  `configs/config.example.yaml`) — это не секрет, но каноническая
  команда запуска фиксируется в README, не переизобретается по флагам.
- **Незаполненные партиции — не инцидент**: `-` в kafka-consumer-groups
  означает «группа не коммитила в партицию», LOG-END-OFFSET 0 — «в
  партиции не было сообщений». Инцидент — только растущий LAG.

## П33 — хаос-сценарии (закрыт)

- Единая точка входа — `./scripts/chaos/chaos.sh`: сам поднимает
  изолированный compose-профиль (`docker_chaos`: kafka, postgres, redis,
  toxiproxy), создаёт прокси 19092 → kafka:9092, прогревает group
  coordinator, ждёт готовности брокера через прокси.
- Пять сценариев, все — real-only (правила 1 и 4):
  - **П33/1** kill Kafka посреди publish (toxiproxy): produce,
    обрыв соединения посреди публикации.
  - **П33/2** e2e reconnect: Kafka переподключается между батчами.
  - **П33/3** kill consumerd посреди батча: дедуп, ноль потерь.
  - **П33/4** kill Redis: fail-open, дедуп через уникальный индекс.
  - **П33/5** kill-тест наблюдаемости: `TestMetrics_KillBroker`
    (internal/ingest), health деградация.
- Успех = `>>> ВСЕ СЦЕНАРИИ П33 ПРОЙДЕНЫ` + зачистка окружения
  (down с удалением контейнеров и сети). Лог прогона:
  `./scripts/chaos/chaos.sh 2>&1 | tee /tmp/chaos-final.log`.
- В CI — отдельная джоба chaos (timeout 30m), запускает скрипт после
  юнит-джобы. Правка хаос-скрипта и сценариев = прогон скрипта локально
  перед пушем.

## П34 — soak и профиль горутин (закрыт)

- Канонический soak: 12 минут,
  `./scripts/load/loadgen.sh -duration 12m -workers 32` (эквивалент
  `./bin/loadgen -duration 12m -rps 5000 -batch 100 -workers 32
  -key epk-dev-123 -out ...`).
- Профиль горутин: `scripts/load/pprof.sh before/after`
  (/debug/pprof/goroutine до и после нагрузки), график —
  `scripts/load/plot.py` → docs/img/goroutines.png. Критерий — delta
  горутин стабилен (допуск ±25), утечек нет.
- Факт прогона: RPS ~5 200, p99 ingest 6–8 мс, p99 end-to-end 1.35 с
  (артефакт single-node 4 vCPU, не деградация кода), goroutine delta 0 —
  PASS. Цели: RPS ≥ 5 000, p99 ingest ≤ 10 мс, p99 e2e ≤ 2 с.
- Soak-крон: `.github/workflows/soak.yml`, ночной, не блокирует PR и
  мерж; падение soak — не блокер, а повод разобраться.
- Замеры — только после разогрева (правило П27); soak не входит в пуш-CI.

## CI (GitHub Actions)

- `.github/workflows/ci.yml` (name: CI; push/PR в main), две джобы:
  - **unit** (timeout 15m): services kafka (apache/kafka:4.0.0, KRaft,
    auto_create_topics off), postgres:17, redis:7-alpine с health-checks;
    шаги — checkout, setup-go (go-version-file: go.mod),
    golangci-lint-action@v7, `go test ./... -race -count=1
    -skip 'TestHealthMatrix_KillDependencies|TestTraceConvergence'` с env
    `TEST_KAFKA_BROKERS=localhost:9092`, `TEST_POSTGRES_DSN` (5432),
    `TEST_REDIS_ADDR=localhost:6379` (CI-порты, не локальные).
  - **chaos** (timeout 30m): `./scripts/chaos/chaos.sh`.
- Скип-причины в unit: матрица П26 требует toxiproxy; TestTraceConvergence
  требует Jaeger (только в локальном компоузе).
- Локальный полный регресс перед пушем: локальный компоуз (29092/55432/56379)
  + `TEST_*` на эти порты + `-race` + chaos.sh. В CI-портах (9092/5432/6379)
  гонять локально бессмысленно — connection refused, проверено.

## Долги (не забыть)

- Фиксация KIP-848 в П13 (см. TODO там же).
- Дубли тестовых хелперов `kafkaBrokers`/`pollOne`/`isTransientFetchErr`
  (consume_test ↔ produce/dlq_writer_test.go) — вычистить в testkit
  (там уже есть CreateTopic).
- Заведение топиков `events`/`events.dlq` в инфраструктуру композ-стека
  (скрипт стендапа): сейчас они созданы вручную на дев-стенде.
- Тесты П13 (consume) перезаписаны на wire-JSON + `Key=source` — при
  ревью сверять семантику (доставка/ределивери до/после коммита), она
  сохранена.
