// Package consume — консюмер Части 2 (П13): consumer group на franz-go
// поверх протокола next-generation rebalance (KIP-848).
//
// Модель конкурентности (правила 9–10 AGENTS.md): одна горутина на
// партицию в assignment — воркеры создаются в OnPartitionsAssigned и
// закрываются в OnPartitionsRevoked/Lost, число воркеров всегда равно
// числу назначенных партиций. Конфиг задаёт число партиций топика, а не
// число воркеров. Errgroup — только WithContext: сбор ошибок poll/
// commit и сторожа ошибок воркеров; воркеры вне errgroup (спавн из
// kgo-колбэков — errgroup.Group не обещает Go из чужих горутин
// параллельно с Wait), их дожидает собственный WaitGroup в Run.
// Коммитер офсетов — отдельная задача.
//
// П14: decode проводного формата produce.eventsJSON (JSON-обёртка
// {id, type, payload, metadata}); source — ключ партиции, который produce
// кладёт при публикации. Формат proto на проводе не используется.
//
// П19: ядовитые записи (не декодируются: битый JSON, пустой ключ,
// неизвестная schema_version) не теряются и не блокируют поток:
// нормальные события батча идут в Handler немедленно, poison-записи —
// в PoisonQueue (ретрай декода с паузами по политике П18, после
// max_retries — публикация в events.dlq с заголовками-причинами).
// Пока poison не решён, батч не коммитится: рестарт перечитает его
// (дедуп П17 и уникальный индекс гасят повторы) — потерь нет.
//
// П21: graceful shutdown. Воркеры обрабатывают батчи не на отменяемом
// родительском контексте, а на дожимном (shutdown ctx): SIGTERM не рвёт
// обработку in-flight — батч дописывается целиком и офсет попадает в
// финальный коммит Close (CommitOnClose). После отмены родительского ctx
// воркерам даётся ShutdownTimeout; по истечении дожим отменяется —
// прерванные батчи считаются необработанными (at-least-once: рестарт
// перечитает, дедуп П17 погасит повторы), счётчик прерванных батчей
// читается владельцем процесса (InterruptedBatches) и логируется там —
// не висит молча.
package consume

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"golang.org/x/sync/errgroup"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
	"github.com/johnbykov1989/eventpipe/internal/obs/tracing"
	"github.com/johnbykov1989/eventpipe/internal/retry"
)

// Consumed — единица доставки обработчику: декодированное событие
// и source из ключа записи (produce.publishGrouped кладёт source
// ключом партиции).
type Consumed struct {
	Source string
	Event  *eventpipev1.Event
}

// wireEvent — проводной формат события в Kafka, тот же, что пишет
// eventsJSON в ingest: id, type, occurred_at (опционально),
// payload (JSON), metadata. OccurredAt — сквозная метка события:
// доходит до БД и делает вычислимой латентность end-to-end
// (created_at − occurred_at); отсутствует только в записях,
// опубликованных до введения поля.
type wireEvent struct {
	ID         string            `json:"id"`
	Type       string            `json:"type"`
	OccurredAt *time.Time        `json:"occurred_at,omitempty"`
	Payload    json.RawMessage   `json:"payload"`
	Metadata   map[string]string `json:"metadata"`
}

// Handler — обработчик батча декодированных событий одной партиции.
// Ошибка обработчика — ошибка консюмера: Run завершается с ней, батч
// не считается обработанным и доедет повторно после последнего коммита.
// Тихий пропуск данных недопустим (правило real-only).
type Handler func(ctx context.Context, events []Consumed) error

// Options — конфигурация консюмера. Число воркеров здесь НЕ задаётся:
// оно равно числу назначенных партиций; конфиг задаёт число партиций
// топика, а не число воркеров (правило 9).
type Options struct {
	Brokers []string
	Topic   string
	GroupID string
	Handler Handler

	// MaxPollRecords — сколько записей забирать за один poll. 0 → 100.
	MaxPollRecords int

	// CommitInterval > 0 — периодический коммит обработанных офсетов
	// отдельной задачей. 0 — без периодического коммита.
	CommitInterval time.Duration

	// CommitOnClose — синхронный коммит обработанных офсетов в Close.
	// false — закрытие без коммита: консюмер, стартовавший с тем же
	// group.id, получит события повторно (так тестируется семантика
	// «до коммита — повторная доставка, после — одна»).
	CommitOnClose bool

	// Poison — очередь ядовитых записей (П19). nil — прежнее поведение
	// П14 (skip + счётчик decodeErrs): совместимость старых тестов.
	Poison *PoisonQueue

	// PoisonRetry — паузы между попытками декодирования ядовитой записи
	// (политика П18; интервалы — из секции retry конфига). Обязательна
	// вместе с Poison: без пауз ретрай-Decode загонит воркер в тугой цикл.
	PoisonRetry retry.Policy

	// ShutdownTimeout (П21) — срок дожима in-flight после отмены
	// родительского ctx: воркеры работают на дожимном контексте и
	// получают таймаут на завершение текущих батчей. 0 — неограниченный
	// дожим (shutdown ждёт воркеров сколько нужно). Отрицательное —
	// ошибка конфигурации.
	ShutdownTimeout time.Duration
}

const (
	workerBuf      = 1024 // буфер батчей на партицию (backpressure)
	defaultMaxPoll = 100

	// pollErrBackoff — пауза между ретраями poll после клиентской ошибки:
	// kgo ретраит сессию группы внутренними циклами, наша пауза только
	// страхует от тугого цикла на поверхностных ошибках.
	pollErrBackoff = 250 * time.Millisecond
	// pollErrLogEvery — минимальный интервал Warn об однотипных poll-ошибках.
	pollErrLogEvery = 5 * time.Second
)

type worker struct {
	ch chan []*kgo.Record
}

// Consumer — консюмер группы: poll-петля, воркеры на партиции, коммитер.
type Consumer struct {
	opts Options
	cl   *kgo.Client

	mu      sync.RWMutex
	workers map[int32]*worker
	g       *errgroup.Group // маркер «Run жив» для onAssigned (спавн — вне errgroup)
	gctx    context.Context

	wctx    context.Context // дожимный контекст воркеров (П21): переживает отмену родителя
	procMu  sync.Mutex
	procOff map[int32]int64 // последний обработанный offset по партиции
	procEpo map[int32]int32 // leader epoch последнего обработанного батча

	decodeErrs atomic.Int64

	// Счётчик клиентских poll-ошибок (обрывы, смена координатора группы):
	// пережёвываются ретраем, но не молча — видны в PollErrors().
	pollErrs atomic.Int64
	// Анти-спам журнала: unix-nano последнего Warn о poll-ошибке.
	lastPollErrLog atomic.Int64

	// П21: дожим in-flight.
	graceExceeded atomic.Bool  // ShutdownTimeout истёк — дожим прерван
	interrupted   atomic.Int64 // сколько батчей прервано таймаутом дожима

	// Спавн воркеров вне errgroup: errgroup.Group не обещает Go из
	// callback-горутин kgo параллельно с Wait в Run — -race ловил
	// Add-vs-Wait на внутренностях группы. Инвариант «к моменту
	// workerWG.Wait() новых Add нет» держится c.mu: Add — только под
	// c.mu при !sealed; Run: seal под c.mu → workerWG.Wait().
	workerWG sync.WaitGroup // воркеры: спавн из onAssigned (kgo-горутины)
	sealed   bool           // Run завершил errgroup: новых воркеров не будет
	werrCh   chan error     // первая ошибка воркера → сторож в errgroup
}

// New создаёт клиента franz-go. Протокол KIP-848 (next-generation rebalance)
// включается опцией kgo.ServerSideBalancer(): появилась в franz-go v1.22.0,
// требует брокеров Kafka 4.0+ (стенд — apache/kafka:4.0.0) и заменяет
// клиентский Balancers(...). Результат подэтапа зафиксирован в AGENTS.md.
func New(opts Options) (*Consumer, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	c := &Consumer{
		opts:    opts,
		workers: make(map[int32]*worker),
		procOff: make(map[int32]int64),
		procEpo: make(map[int32]int32),
	}
	copts := []kgo.Opt{
		kgo.SeedBrokers(opts.Brokers...),
		kgo.ConsumerGroup(opts.GroupID),
		kgo.ConsumeTopics(opts.Topic),
		// KIP-848: next-generation rebalance protocol, координация на брокере.
		kgo.ServerSideBalancer(),
		// Новый член группы без закоммиченных офсетов читает с начала топика.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Коммиты — только наши: периодические (отдельная задача) и/или Close.
		kgo.DisableAutoCommit(),
		// Свой revoke без автокоммита: переопределение колбэка выключает
		// дефолтный autocommit-on-revoke franz-go — иначе «фаза до коммита»
		// теста не сработала бы (офсеты уезжали бы молча при закрытии).
		kgo.OnPartitionsAssigned(c.onAssigned),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onLost),
	}
	cl, err := kgo.NewClient(copts...)
	if err != nil {
		return nil, fmt.Errorf("consume: kgo.NewClient: %w", err)
	}
	c.cl = cl
	return c, nil
}

func (o Options) validate() error {
	if len(o.Brokers) == 0 {
		return fmt.Errorf("consume: brokers пуст")
	}
	if o.Topic == "" {
		return fmt.Errorf("consume: topic пуст")
	}
	if o.GroupID == "" {
		return fmt.Errorf("consume: group_id пуст")
	}
	if o.Handler == nil {
		return fmt.Errorf("consume: handler не задан")
	}
	if o.Poison != nil && o.PoisonRetry.Attempts < 1 {
		return fmt.Errorf("consume: poison_retry.attempts = %d, ожидалось >= 1", o.PoisonRetry.Attempts)
	}
	if o.ShutdownTimeout < 0 {
		return fmt.Errorf("consume: shutdown_timeout = %v, ожидалось >= 0", o.ShutdownTimeout)
	}
	return nil
}

// Run запускает консюмера и блокируется до отмены ctx или первой ошибки
// (обработчик, коммитер или fetch). Нормальное завершение: отменить ctx,
// дождаться Run, затем Close — порядок обязателен.
//
// П21: после отмены ctx poll-петля завершается немедленно, а воркеры
// продолжают обработку in-flight на дожимном контексте (wctx): батчи
// дописываются целиком. Дожим ограничен ShutdownTimeout — по истечении
// wctx отменяется, прерванные батчи считаются необработанными
// (at-least-once). После возврата Run все воркеры завершены и procOff
// отражает всё фактически обработанное — Close (CommitOnClose) коммитит
// ровно это. Порядок in-flight → коммит обеспечивает Run перед Close.
//
// Воркеры — вне errgroup (спавн из onAssigned в kgo-горутинах): их дожим
// и завершение дожидает Run через workerWG.Wait после seal; первая
// ошибка воркера транслируется сторожем в errgroup (Run возвращает её
// первой, errgroup отменяет gctx — pollLoop и commitLoop выходят).
func (c *Consumer) Run(ctx context.Context) error {
	// Errgroup — сбор ошибок poll/commit и сторожа воркеров; лимитирование
	// не нужно — задач фиксированное число, воркеры вне errgroup.
	g, gctx := errgroup.WithContext(ctx)
	c.mu.Lock()
	c.g, c.gctx = g, gctx
	c.mu.Unlock()

	// Дожимный контекст воркеров: WithoutCancel — родительский SIGTERM
	// его не отменяет; отменить может только таймер дожима или выход
	// из Run.
	wctx, wcancel := context.WithCancel(context.WithoutCancel(ctx))
	c.mu.Lock()
	c.wctx = wctx
	c.werrCh = make(chan error, 1)
	c.mu.Unlock()

	runDone := make(chan struct{})
	defer func() {
		wcancel()
		close(runDone)
	}()

	// Таймер дожима (П21): стартует по отмене родительского ctx.
	// Не в errgroup — он должен переживать завершение pollLoop и не
	// участвовать в сборе ошибок; завершается гарантированно: либо
	// истечение таймера, либо закрытие runDone в defer Run.
	go func() {
		select {
		case <-ctx.Done():
		case <-runDone:
			return
		}
		if c.opts.ShutdownTimeout <= 0 {
			return // неограниченный дожим: воркеры доделают сами
		}
		t := time.NewTimer(c.opts.ShutdownTimeout)
		defer t.Stop()
		select {
		case <-t.C:
			c.graceExceeded.Store(true)
			wcancel()
		case <-runDone:
		}
	}()

	// Мост ошибок воркеров в errgroup: воркеры вне errgroup (спавн из
	// onAssigned в kgo-горутинах). Первая ошибка воркера возвращается
	// сторожем — errgroup отменяет gctx, pollLoop/commitLoop выходят,
	// Run возвращает её первой. Внутренний select закрывает гонку
	// «ошибка воркера и отмена одновременно»: приоритет ошибке.
	g.Go(func() error {
		select {
		case werr := <-c.werrCh:
			return werr
		case <-gctx.Done():
			select {
			case werr := <-c.werrCh:
				return werr
			default:
				return nil // штатное выключение: дожим воркеров — вне errgroup
			}
		}
	})

	g.Go(func() error {
		defer c.closeWorkers()
		return c.pollLoop(gctx)
	})
	if c.opts.CommitInterval > 0 {
		g.Go(func() error { return c.commitLoop(gctx) })
	}
	gerr := g.Wait()

	// Seal под тем же мьютексом, где onAssigned делает Add: с этого
	// момента новых Add нет — инвариант для workerWG.Wait(). onAssigned
	// при sealed отбрасывает assignment (как при g == nil): батчи доедут
	// позже, at-least-once.
	c.mu.Lock()
	c.sealed = true
	c.mu.Unlock()

	c.workerWG.Wait() // дожим всех воркеров до возврата Run: in-flight → коммит
	return gerr
}

// pollLoop — батчевое чтение: PollRecords → раскладка по партициям →
// воркеры (одна горутина на партицию). На выходе закрывает каналы
// воркеров, чтобы они завершились: их дожидает workerWG.Wait в Run,
// а не errgroup.
//
// Клиентские poll-ошибки (обрыв соединения, NOT_COORDINATOR и прочие
// сбои сессии группы) НЕ фатальны: franz-go возвращает их наружу и
// продолжает ретраить внутренними циклами — консюмер обязан продолжать
// poll, иначе умирает на первом же переехавшем координаторе (П23,
// e2e reconnect). Фатальны только ошибки воркеров/коммитера.
func (c *Consumer) pollLoop(ctx context.Context) error {
	defer c.closeWorkers()
	maxPoll := c.opts.MaxPollRecords
	if maxPoll <= 0 {
		maxPoll = defaultMaxPoll
	}
	for {
		if ctx.Err() != nil {
			return nil // штатное выключение: реальная ошибка уже в errgroup
		}
		fetches := c.cl.PollRecords(ctx, maxPoll)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil {
			c.pollErrs.Add(1)
			c.notePollErr(err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(pollErrBackoff):
			}
			continue
		}
		var ferr error
		fetches.EachError(func(_ string, _ int32, err error) {
			if ferr == nil {
				ferr = fmt.Errorf("consume: fetch: %w", err)
			}
		})
		if ferr != nil {
			return ferr
		}
		if fetches.Empty() {
			continue
		}
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if ferr != nil || len(p.Records) == 0 {
				return
			}
			c.dispatch(ctx, p.Partition, p.Records)
		})
		if ferr != nil {
			return ferr
		}
	}
}

// notePollErr — Warn о клиентской poll-ошибке не чаще pollErrLogEvery:
// kgo возвращает ошибку на каждый poll, спамить журнал не годится
// (П21-принцип: сбой не исчезает молча, но и не тонет в повторах).
func (c *Consumer) notePollErr(err error) {
	now := time.Now().UnixNano()
	last := c.lastPollErrLog.Load()
	if last != 0 && now-last < pollErrLogEvery.Nanoseconds() {
		return
	}
	if !c.lastPollErrLog.CompareAndSwap(last, now) {
		return
	}
	slog.Warn("consume: ошибка poll, продолжаю с ретраем", "err", err)
}

// PollErrors — сколько клиентских poll-ошибок пережёвано ретраем
// (для метрик и тестов: сбой сессии группы виден, но не молчит).
func (c *Consumer) PollErrors() int64 {
	return c.pollErrs.Load()
}

// dispatch кладёт батч партиции в воркер. Если воркера уже нет (партиция
// отозвана) — батч отбрасывается: он не обработан и не закоммичен, при
// новой доставке доедет. Отмена ctx — тоже дроп: честный at-least-once.
func (c *Consumer) dispatch(ctx context.Context, part int32, recs []*kgo.Record) {
	c.mu.RLock()
	w := c.workers[part]
	c.mu.RUnlock()
	if w == nil {
		return
	}
	select {
	case w.ch <- recs:
	case <-ctx.Done():
	}
}

// graceAbort — воркер понял, что обработку прервал таймаут дожима, а не
// реальный отказ: батч считается необработанным (at-least-once, рестарт
// перечитает), сбой не считается ошибкой консюмера — Run вернёт nil,
// а владелец процесса залогирует факт по InterruptedBatches (П21:
// «не висит молча»).
func (c *Consumer) graceAbort(ctx context.Context) bool {
	return ctx.Err() != nil && c.graceExceeded.Load()
}

// runWorker — одна горутина на партицию: decode → обработка батча →
// отметка последнего обработанного offset (его забирает коммитер).
// Канал закрывается при revoke/shutdown; буфер досчитывается до конца.
// Первую ошибку записывает вызывающая горутина (onAssigned → мост в
// errgroup, семантика «первая ошибка»).
//
// П21: обработка идёт на дожимном контексте (wctx) — SIGTERM не рвёт
// батч посередине; превышение ShutdownTimeout прерывает Handler по ctx,
// батч остаётся необработанным.
//
// П19-семантика батча: нормальные события — в Handler немедленно;
// ядовитые — poisonToDLQ (ретрай декода, затем events.dlq). Батч
// закоммичен, только когда разрешены ВСЕ его poison-записи: offset
// ядовитой записи не маскируется обработанными после неё — рестарт
// перечитает батч целиком, дедуп П17 погасит повторы нормальных.
func (c *Consumer) runWorker(ctx context.Context, part int32, w *worker) error {
	for recs := range w.ch {
		// П25: сквозной трейс. Все события батча одного publish-запроса
		// несут один traceparent (v1-решение) — контекст берём из заголовков
		// первой записи; спан consume.batch вкладывается в publish-спан.
		tp := make(map[string][]byte, 1)
		for _, r := range recs {
			if r == nil {
				continue
			}
			found := false
			for _, h := range r.Headers {
				if h.Key == tracing.TraceparentHeader {
					tp[h.Key] = h.Value
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		tracer := otel.Tracer("eventpipe/consume")
		bctx, span := tracer.Start(tracing.ExtractTrace(ctx, tp), "consume.batch",
			trace.WithAttributes(attribute.Int("events.count", len(recs))))
		consumed := make([]Consumed, 0, len(recs))
		pending := make([]*kgo.Record, 0)
		var last *kgo.Record
		for _, r := range recs {
			ev, err := decodeRecord(r)
			if err != nil {
				// П19: ядовитая запись не теряется и не блокирует поток.
				// Poison == nil — прежнее поведение П14: skip + счётчик
				// (совместимость старых тестов и конфигураций без DLQ).
				if c.opts.Poison == nil {
					c.decodeErrs.Add(1)
					continue
				}
				c.decodeErrs.Add(1)
				pending = append(pending, r)
				continue
			}
			consumed = append(consumed, ev)
			last = r
		}
		if len(consumed) > 0 {
			if err := c.opts.Handler(bctx, consumed); err != nil {
				span.SetStatus(codes.Error, err.Error())
				if c.graceAbort(ctx) {
					c.interrupted.Add(1)
					span.End()
					return nil
				}
				return fmt.Errorf("consume: партиция %d: обработчик: %w", part, err)
			}
		}
		for _, r := range pending {
			// Отмена ctx внутри poison-цикла — возврат ошибки: батч не
			// обработан до конца и не закоммичен (at-least-once), при
			// рестарте перечитается. Это НЕ тихая потеря. Исключение —
			// дожимная отмена по таймауту (П21): тоже at-least-once,
			// но не сбой консюмера.
			if err := c.poisonToDLQ(ctx, part, r); err != nil {
				if c.graceAbort(ctx) {
					c.interrupted.Add(1)
					span.End()
					return nil
				}
				return err
			}
			last = r
		}
		if last == nil {
			continue // пустой батч: хранилище и коммитер не дёргаются
		}
		c.procMu.Lock()
		if off, ok := c.procOff[part]; !ok || last.Offset > off {
			c.procOff[part] = last.Offset
			c.procEpo[part] = last.LeaderEpoch
		}
		c.procMu.Unlock()
		span.End()
	}
	return nil
}

// poisonToDLQ — судьба одной ядовитой записи в живой сессии:
//   - повторный декод: если запись «вылечилась» (декодер обновился в
//     живой сессии, осознанный сценарий rolling-обновления), она
//     обрабатывается немедленно — дедуп П17 гасит повтор;
//   - каждая неудачная попытка — OnPoison: счётчик по адресу записи
//     (in-memory, осознанное ограничение v1); до порога — ретрай,
//     после порога — публикация в events.dlq;
//   - отказ DLQ-писателя — тоже попытка: цикл продолжается с паузами,
//     батч не закоммичен, запись не теряется;
//   - паузы — NextBackoff(attempt) политики П18 (экспонента + джиттер
//     из секции retry конфига).
//
// Возврат nil — запись разрешена (DLQ или вылечилась), батч можно
// коммитить. Возврат ctx.Err() — отмена во время паузы: батч не
// закоммичен, запись доедет после рестарта.
func (c *Consumer) poisonToDLQ(ctx context.Context, part int32, r *kgo.Record) error {
	attempt := 0
	for {
		ev, derr := decodeRecord(r)
		if derr == nil {
			// Запись «вылечилась»: обработка немедленно, вне общего батча.
			if err := c.opts.Handler(ctx, []Consumed{ev}); err != nil {
				return fmt.Errorf("consume: партиция %d: обработчик: %w", part, err)
			}
			return nil
		}
		reason := ClassifyDecodeError(derr)
		cause := NewDLQCause(reason, derr, string(r.Key), c.opts.Topic, r.Partition, r.Offset)
		sent, werr := c.opts.Poison.OnPoison(ctx, r.Value, cause)
		if werr == nil && sent {
			return nil
		}
		attempt++
		pause := c.opts.PoisonRetry.NextBackoff(attempt)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// decodeRecord — decode проводной записи: JSON-обёртка события
// (формат produce.eventsJSON) + source из ключа партиции. Пустой ключ —
// ошибка decode (маркер ErrEmptyKey): событий без source на проводе не
// существует (produce fail-closed на пустом source), значит это либо
// чужая запись, либо повреждение — в DLQ-слой П19.
//
// Версионный gate (П19): metadata.schema_version — 1 или отсутствует
// (записи П14 совместимы). Неизвестная версия — реальная ветка
// декодера: маркер ErrUnknownSchema → причина DLQReasonUnknownSchema.
//
// OccurredAt из проводного JSON (если есть) прокидывается в proto-событие:
// дальше handler.go мапит её в repo и БД. Записи без occurred_at
// (опубликованные до введения поля) дают nil — в БД NULL.
func decodeRecord(r *kgo.Record) (Consumed, error) {
	var wire wireEvent
	if err := json.Unmarshal(r.Value, &wire); err != nil {
		return Consumed{}, fmt.Errorf("decode: %w", err)
	}
	source := string(r.Key)
	if source == "" {
		return Consumed{}, fmt.Errorf("decode: %w", ErrEmptyKey)
	}
	if v, ok := wire.Metadata["schema_version"]; ok && v != "1" {
		return Consumed{}, fmt.Errorf("decode: %w: %q (поддерживается 1)", ErrUnknownSchema, v)
	}
	var occurredAt *timestamppb.Timestamp
	if wire.OccurredAt != nil {
		occurredAt = timestamppb.New(*wire.OccurredAt)
	}
	return Consumed{
		Source: source,
		Event: &eventpipev1.Event{
			Id:         wire.ID,
			Type:       wire.Type,
			OccurredAt: occurredAt,
			Payload:    []byte(wire.Payload),
			Metadata:   wire.Metadata,
		},
	}, nil
}

// commitSync — синхронный коммит офсетов; CommitOffsetsSync не возвращает
// значение, ошибка приходит только в onDone.
func (c *Consumer) commitSync(ctx context.Context, offs map[string]map[int32]kgo.EpochOffset) error {
	var cerr error
	c.cl.CommitOffsetsSync(ctx, offs, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, _ *kmsg.OffsetCommitResponse, err error) {
		cerr = err
	})
	if cerr != nil {
		return fmt.Errorf("consume: commit: %w", cerr)
	}
	return nil
}

// commitLoop — коммитер офсетов: отдельная задача, тикает с CommitInterval
// и синхронно коммитит обработанные офсеты (+1: Kafka коммитит следующий
// к обработке offset).
func (c *Consumer) commitLoop(ctx context.Context) error {
	t := time.NewTicker(c.opts.CommitInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			offs := c.snapshot()
			if offs == nil {
				continue
			}
			if err := c.commitSync(ctx, offs); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

// snapshot — снимок обработанных офсетов для коммита (+1, leader epoch).
func (c *Consumer) snapshot() map[string]map[int32]kgo.EpochOffset {
	c.procMu.Lock()
	defer c.procMu.Unlock()
	if len(c.procOff) == 0 {
		return nil
	}
	out := map[string]map[int32]kgo.EpochOffset{
		c.opts.Topic: make(map[int32]kgo.EpochOffset, len(c.procOff)),
	}
	for p, off := range c.procOff {
		out[c.opts.Topic][p] = kgo.EpochOffset{Epoch: c.procEpo[p], Offset: off + 1}
	}
	return out
}

// Commit — ручной синхронный коммит обработанных офсетов (для консюмеров
// без периодического коммита).
func (c *Consumer) Commit(ctx context.Context) error {
	offs := c.snapshot()
	if offs == nil {
		return nil
	}
	return c.commitSync(ctx, offs)
}

// Close закрывает клиента. При CommitOnClose — синхронный финальный коммит
// обработанных офсетов: контекст для коммита отвязан от отмены, чтобы
// завершающий коммит пережил отмену ctx. Вызывается после завершения Run.
func (c *Consumer) Close(ctx context.Context) error {
	var err error
	if c.opts.CommitOnClose {
		cctx := context.WithoutCancel(ctx)
		if cerr := c.commitSync(cctx, c.snapshot()); cerr != nil {
			err = fmt.Errorf("consume: close commit: %w", cerr)
		}
	}
	c.cl.Close()
	return err
}

// GraceExceeded — П21: дожим in-flight при выключении не уложился в
// ShutdownTimeout. Владелец процесса логирует это при выключении.
func (c *Consumer) GraceExceeded() bool {
	return c.graceExceeded.Load()
}

// InterruptedBatches — П21: сколько батчей прервано таймаутом дожима
// (не считаются сбоем: at-least-once — рестарт перечитает, дедуп П17
// погасит повторы). Владелец процесса логирует при выключении.
func (c *Consumer) InterruptedBatches() int64 {
	return c.interrupted.Load()
}

// onAssigned — для каждой назначенной партиции создаётся ровно один
// воркер (горутина); их число равно размеру assignment и пересоздаётся
// на каждом rebalance. Воркеры получают дожимный контекст (П21).
//
// Спавн — вне errgroup: errgroup.Group не обещает Go из callback-горутин
// kgo параллельно с Wait в Run (race Add-vs-Wait на внутренностях).
// Собственный WaitGroup: Add — только под c.mu при !sealed, Run —
// seal под c.mu → workerWG.Wait. Инвариант «к моменту Wait новых Add
// нет» держится одним мьютексом, без опоры на дренаж колбэков kgo.
func (c *Consumer) onAssigned(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
	c.mu.Lock()
	wctx := c.wctx
	if c.g == nil || c.sealed {
		c.mu.Unlock()
		return // assignment до Run / после seal: батчи отбрасываются и доедут позже
	}
	newWorkers := make(map[int32]*worker, len(parts))
	for _, ps := range parts {
		for _, p := range ps {
			w := &worker{ch: make(chan []*kgo.Record, workerBuf)}
			c.workers[p] = w
			newWorkers[p] = w
		}
	}
	c.workerWG.Add(len(newWorkers)) // под c.mu при !sealed: инвариант Add-before-Wait
	c.mu.Unlock()
	for p, w := range newWorkers {
		go func(p int32, w *worker) {
			defer c.workerWG.Done()
			if werr := c.runWorker(wctx, p, w); werr != nil {
				c.recordWorkerErr(werr)
			}
		}(p, w)
	}
}

// recordWorkerErr — первая ошибка воркера уходит в мост Run (канал на 1):
// сторож в errgroup возвращает её, errgroup отменяет gctx — pollLoop и
// commitLoop выходят, Run возвращает ошибку первой. Последующие ошибки
// воркеров отброшены (семантика errgroup — первая ошибка).
func (c *Consumer) recordWorkerErr(err error) {
	select {
	case c.werrCh <- err:
	default: // первая ошибка уже в канале
	}
}

// onRevoked / onLost — партиции уходят: воркеру закрывается канал,
// буфер досчитывается; завершение воркеров дожидает workerWG.Wait в Run.
func (c *Consumer) onRevoked(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
	c.stopPartitions(parts)
}

func (c *Consumer) onLost(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
	c.stopPartitions(parts)
}

func (c *Consumer) stopPartitions(parts map[string][]int32) {
	for _, ps := range parts {
		for _, p := range ps {
			c.mu.Lock()
			w, ok := c.workers[p]
			delete(c.workers, p)
			c.mu.Unlock()
			if ok {
				close(w.ch)
			}
		}
	}
}

// closeWorkers — финальная остановка всех воркеров (после pollLoop):
// закрывает каналы; завершение горутин воркеров дожидает workerWG.Wait в Run.
func (c *Consumer) closeWorkers() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for p, w := range c.workers {
		close(w.ch)
		delete(c.workers, p)
	}
}

// AssignedPartitions — текущий размер assignment (для тестов и наблюдения).
func (c *Consumer) AssignedPartitions() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.workers)
}

// DecodeErrors — сколько записей не декодировалось (poison-записи).
// С П19 счётчик учитывает КАЖДУЯ неудачная попытка декода: как skip-режим
// (Poison == nil), так и перевод в DLQ-очередь. Точный путь poison
// виден в метриках DLQ (П24: ep_dlq_lag).
func (c *Consumer) DecodeErrors() int64 {
	return c.decodeErrs.Load()
}
