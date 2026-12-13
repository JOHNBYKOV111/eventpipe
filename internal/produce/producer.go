// Package produce — публикация событий в Kafka через franz-go.
// П4: продюсер с acks=all и idempotent-записью: запись подтверждается
// только после репликации на все in-sync реплики, а ретраи не порождают
// дубликатов (брокер дедуплицирует по producer id + sequence).
// П5: поверх доставки — ретрай-политика: сетевые ошибки (ECONNREFUSED на
// docker stop, таймауты, обрывы) повторяются с экспоненциальным backoff
// и джиттером; валидационные ошибки и ошибки контекста не ретраются.
// П18: ретрай-логика переезжает в internal/retry — produce задаёт только
// константы политики и классификатор сетевых ошибок; формула NextBackoff
// и оболочка Run — одна точка правды в retry.
// П21: flush in-flight — последняя ступень graceful shutdown: буфер
// клиента дожидается доставки по дедлайну владельца; недождавшиеся
// записи не исчезают молча — Flush возвращает ошибку, владелец логирует
// (at-least-once в БД гасит повторы, потеря не тишина).
package produce

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/config"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
	"github.com/johnbykov1989/eventpipe/internal/retry"
)

// HeaderEventID — заголовок, который продюсер кладёт на каждое сообщение:
// единственный ключ сквозной трассировки от ingest до downstream.
// Consumer в тесте сверяет его байт-в-байт.
const HeaderEventID = "event_id"

// produceRequestTimeout — дедлайн на одну попытку доставки: включает
// ожидание acks=all от всех ISR. Осознанно: брокер дольше 10 секунд —
// это уже деградация, а не норма.
const produceRequestTimeout = 10 * time.Second

// Параметры ретрай-политики публикации. Пока константы пакета; на шаге
// подключения конфига переедут в config.Kafka с валидацией и дефолтами.
const (
	publishAttempts = 5 // всего попыток, включая первую
	publishBase     = 200 * time.Millisecond
	publishMax      = 5 * time.Second // потолок одного ожидания
	publishJitter   = 0.3             // ±30% — защита от синхронного стада
)

// Producer — обёртка над franz-go. Конфигурация приходит целиком из
// config.Kafka: одно место правды, YAML/env перекрывают дефолты, и ни одна
// настройка из конфига не может «молча» не примениться.
// Нулевое значение не пригодно к работе: все методы fail-closed.
type Producer struct {
	client *kgo.Client
	topic  string
	policy retry.Policy
}

// Topic — топик, в который публикует продюсер (из config.Kafka).
// Нужен тестам: readback читает тот же топик, что пишет продюсер.
func (p *Producer) Topic() string {
	return p.topic
}

// acksFromConfig маппит строку из конфига на настройку franz-go.
// Неизвестное значение — ошибка, а не тихий дефолт: опечатка в YAML
// должна ронять старт, а не менять гарантии доставки.
func acksFromConfig(s string) (kgo.Acks, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "all":
		return kgo.AllISRAcks(), nil
	case "1", "leader":
		return kgo.LeaderAck(), nil
	case "0", "none":
		return kgo.NoAck(), nil
	default:
		return kgo.Acks{}, fmt.Errorf("produce: kafka.producer.acks %q не распознано (допустимо: all, 1, 0)", s)
	}
}

// NewProducer конструирует продюсер из конфига. Fail-fast на всё, что
// бессмысленно в рантайме: пустые брокеры/топик, неизвестный acks,
// конфликт idempotence и ослабленных acks, нулевой буфер.
//
// Idempotent-запись в franz-go включена по умолчанию; она совместима
// только с acks=all — несовместимые комбинации отсекаем здесь.
//
// Ретрай-политика собирается из констант пакета (П18): формула и оболочка
// живут в retry. Источник джиттера — пакетный rand: Publish зовётся из
// конкурентных горутин gRPC, а пакетный rand потокобезопасен; личный
// *rand.Rand на продюсер дал бы гонку под -race.
func NewProducer(cfg config.Kafka) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("produce: пустой список брокеров")
	}
	for _, b := range cfg.Brokers {
		if strings.TrimSpace(b) == "" {
			return nil, fmt.Errorf("produce: пустой брокер в списке %q", cfg.Brokers)
		}
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, errors.New("produce: пустой топик")
	}
	if cfg.Producer.MaxBufferedRecords <= 0 {
		return nil, fmt.Errorf("produce: kafka.producer.max_buffered_records = %d, ожидалось > 0", cfg.Producer.MaxBufferedRecords)
	}

	acks, err := acksFromConfig(cfg.Producer.Acks)
	if err != nil {
		return nil, err
	}
	if cfg.Producer.Idempotent && acks != kgo.AllISRAcks() {
		return nil, fmt.Errorf("produce: idempotent требует acks=all, в конфиге %q", cfg.Producer.Acks)
	}

	policy := retry.NewPolicy(publishAttempts, publishBase, publishMax, publishJitter)
	// Константы выше корректны всегда; Validate при первом Run — страховка
	// на случай правки констант, fail-closed без тихого дефолта.

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("eventpipe-producer"),
		// Acks из конфига: acksFromConfig уже провалидировал значение, а
		// несовместимость с идемпотентностью отсечена выше. Раньше здесь
		// стоял жёсткий LeaderAck() («для теста П34»): проверка конфига
		// проходила, но в клиент уходило ослабленное значение, и
		// идемпотентный клиент падал с «idempotency requires acks=all»
		// на ЛЮБОЙ конфиг — фикс: значение из конфига доходит до kgo.
		kgo.RequiredAcks(acks),
		kgo.RecordDeliveryTimeout(produceRequestTimeout),
		kgo.MaxBufferedRecords(cfg.Producer.MaxBufferedRecords),
		// A/B-тест П34 (2026-12-12): linger 10 мс проверен на 2×(прогрев+3 прогона).
		// Серверная гистограмма ep_publish_latency_seconds: средняя 22.8 мс с linger
		// против 7.8 мс без; доля батчей ≤5 мс 73.8% против 87.7%. Цена подтверждена,
		// польза при батчевости PublishGroups не видна — опция удалена.
		// Партиционер по ключу (source): same key → same partition,
		// murmur2-совместимый (как дефолтный Java-партиционер Kafka;
		// hasher nil = «partitions exactly how Kafka does»). Порядок
		// событий внутри source сохраняется; дефолтный sticky-партиционер
		// franz-go ключ игнорирует, и записи уходят в одну партицию.
		// Используем KafkaPartitioner() из partitioner.go — FNV-1a по source,
		// чтобы распределять события по всем партициям (не sticky в одну).
		kgo.RecordPartitioner(KafkaPartitioner()),
		// Fail-closed в «чёрной дыре» сети: без этой опции отправленная
		// идемпотентная запись, чей ответ был проглочен сетью (toxiproxy
		// timeout, тихий обрыв), не разрешается ни по ctx, ни по
		// RecordDeliveryTimeout — ProduceSync зависает навечно. Опция
		// разрешает отмену ctx: цена — теоретический дубль, если запрос
		// всё же дошёл до брокера; downstream дедуплицирует по event_id.
		kgo.AllowIdempotentProduceCancellation(),
	}
	if !cfg.Producer.Idempotent {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("produce: kgo.NewClient: %w", err)
	}
	return &Producer{client: client, topic: cfg.Topic, policy: policy}, nil
}

// Ping проверяет достижимость кластера через метаданные. Вызывать на старте
// сервиса: не стартуем с мёртвым брокером, чтобы узнать об этом на первой записи.
func (p *Producer) Ping(ctx context.Context) error {
	if err := p.failClosed(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, produceRequestTimeout)
	defer cancel()
	p.client.ForceMetadataRefresh()
	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("produce: ping кластера: %w", err)
	}
	return nil
}

// Publish пишет событие синхронно: успех только после acks=all.
// Ключ — source (события одного источника сохраняют порядок в партиции),
// заголовки — event_id, payload — как есть.
//
// Ретраится только запись. Валидация — без попыток и без сна: пустой
// source или eventID не станут корректнее от ожидания. Сетевые ошибки
// повторяются по isNetRetriable с backoff по формуле retry.NextBackoff;
// контекстное ожидание между попытками уважает отмену.
func (p *Producer) Publish(ctx context.Context, source, eventID string, payload []byte) error {
	if err := p.failClosed(); err != nil {
		return err
	}
	if strings.TrimSpace(source) == "" {
		return errors.New("produce: пустой source — нечего класть в ключ партиции")
	}
	if strings.TrimSpace(eventID) == "" {
		return errors.New("produce: пустой eventID — нечего класть в заголовок event_id")
	}
	if ctx.Err() != nil {
		return fmt.Errorf("produce: контекст отменён до записи: %w", ctx.Err())
	}

	tracer := otel.Tracer("eventpipe/produce")
	ctx, span := tracer.Start(ctx, "produce.Publish", trace.WithAttributes(
		attribute.String("event_id", eventID),
		attribute.String("source", source),
		attribute.String("messaging.system", "kafka"),
		attribute.String("messaging.destination.name", p.topic),
	))
	defer span.End()

	hdrMap := map[string][]byte{HeaderEventID: []byte(eventID)}
	hdrMap = tracing.InjectTrace(ctx, hdrMap)
	hdrs := make([]kgo.RecordHeader, 0, len(hdrMap))
	for k, v := range hdrMap {
		hdrs = append(hdrs, kgo.RecordHeader{Key: k, Value: v})
	}

	rec := &kgo.Record{
		Topic:   p.topic,
		Key:     []byte(source),
		Headers: hdrs,
		Value:   payload,
	}

	op := func() error {
		// Свежий дедлайн на каждую попытку: RecordDeliveryTimeout в
		// kgo-клиенте страхует in-flight запись, а этот таймаут страхует
		// ожидание acks сверху. Сырая ошибка — чтобы классификатор видел
		// исходную причину без обёрток.
		attemptCtx, cancel := context.WithTimeout(ctx, produceRequestTimeout)
		defer cancel()
		err := p.client.ProduceSync(attemptCtx, rec).FirstErr()
		if err != nil {
			// Отменённая идемпотентная запись могла быть обработана
			// брокером, а могла и не дойти: внутренний счётчик sequence
			// теперь ненадёжен, следующая попытка может упереться в
			// OUT_OF_ORDER_SEQUENCE. Сбрасываем состояние продюсера
			// по топику — штатный механизм franz-go для этого случая.
			p.client.PurgeTopicsFromProducing(p.topic)
		}
		return err
	}

	if err := p.policy.Run(ctx, op, isNetRetriable); err != nil {
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("produce: запись в топик %q: %w", p.topic, err)
	}
	return nil
}

// Flush (П21) — дожим in-flight: блокируется, пока все буферизованные
// записи клиента не доставятся (или ctx не истечёт). Вызывать перед
// Close в graceful shutdown основного сервиса, последней ступенью
// (после дожима обработчика, коммита офсетов и закрытия pgxpool).
// Дедлайн задаёт владелец процесса: flush дольше дедлайна — ошибка,
// недоставленные записи не исчезают молча (владелец логирует; сбойная
// доставка дальше по цепочке — забота at-least-once конвейера).
// После успешного Flush буфер пуст, Close закрывает соединения без потерь.
func (p *Producer) Flush(ctx context.Context) error {
	if err := p.failClosed(); err != nil {
		return err
	}
	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf("produce: flush in-flight: %w", err)
	}
	return nil
}

// Close ждёт завершения всех in-flight записей и закрывает соединения.
// Вызывать из graceful shutdown основного сервиса. Явный дожим буфера —
// Flush (П21): Close без него закрывает соединения немедленно, и
// не доставленные записи fail-аются молча.
func (p *Producer) Close() {
	if p == nil || p.client == nil {
		return
	}
	p.client.Close()
}

// failClosed — нулевое значение Producer не пишет в Kafka и не паникует:
// конструктор мог не вызваться (ошибка конфигурации, забытая инициализация).
func (p *Producer) failClosed() error {
	if p == nil || p.client == nil {
		return errors.New("produce: нулевой Producer — конструктор NewProducer не вызван")
	}
	return nil
}
