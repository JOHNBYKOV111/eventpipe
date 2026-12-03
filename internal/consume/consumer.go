// Package consume — консюмер Части 2 (П13): consumer group на franz-go
// поверх протокола next-generation rebalance (KIP-848).
//
// Модель конкурентности (правила 9–10 AGENTS.md): одна горутина на
// партицию в assignment — воркеры создаются в OnPartitionsAssigned и
// закрываются в OnPartitionsRevoked/Lost, число воркеров всегда равно
// числу назначенных партиций. Конфиг задаёт число партиций топика, а не
// число воркеров. Errgroup — только WithContext (сбор ошибок и ожидание
// завершения воркеров), отмена — через общий ctx. Коммитер офсетов —
// отдельная задача.
//
// П14: decode проводного формата produce.eventsJSON (JSON-обёртка
// {id, type, payload, metadata}); source — ключ партиции, который produce
// кладёт при публикации. Формат proto на проводе не используется.
package consume

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

// Consumed — единица доставки обработчику: декодированное событие
// и source из ключа записи (produce.publishGrouped кладёт source
// ключом партиции).
type Consumed struct {
	Source string
	Event  *eventpipev1.Event
}

// wireEvent — проводной формат события в Kafka, тот же, что пишет
// produce.eventsJSON: id, type, payload (JSON), metadata.
// occurred_at в проводной формат v1 не входит — в БД NULL; осознанное
// ограничение v1, фиксируется в AGENTS.md.
type wireEvent struct {
	ID       string            `json:"id"`
	Type     string            `json:"type"`
	Payload  json.RawMessage   `json:"payload"`
	Metadata map[string]string `json:"metadata"`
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
}

const (
	workerBuf      = 1024 // буфер батчей на партицию (backpressure)
	defaultMaxPoll = 100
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
	g       *errgroup.Group
	gctx    context.Context

	procMu  sync.Mutex
	procOff map[int32]int64 // последний обработанный offset по партиции
	procEpo map[int32]int32 // leader epoch последнего обработанного батча

	decodeErrs atomic.Int64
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
	return nil
}

// Run запускает консюмера и блокируется до отмены ctx или первой ошибки
// (обработчик, коммитер или fetch). Нормальное завершение: отменить ctx,
// дождаться Run, затем Close — порядок обязателен.
func (c *Consumer) Run(ctx context.Context) error {
	// Errgroup только как WithContext: сбор ошибок и ожидание завершения
	// воркеров; лимитирование не нужно — воркеров столько, сколько партиций.
	g, gctx := errgroup.WithContext(ctx)
	c.mu.Lock()
	c.g, c.gctx = g, gctx
	c.mu.Unlock()

	g.Go(func() error {
		defer c.closeWorkers()
		return c.pollLoop(gctx)
	})
	if c.opts.CommitInterval > 0 {
		g.Go(func() error { return c.commitLoop(gctx) })
	}
	return g.Wait()
}

// pollLoop — батчевое чтение: PollRecords → раскладка по партициям →
// воркеры (одна горутина на партицию). На выходе закрывает каналы
// воркеров, чтобы errgroup дождалась их завершения.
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
			return fmt.Errorf("consume: poll: %w", err)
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

// runWorker — одна горутина на партицию: decode → обработка батча →
// отметка последнего обработанного offset (его забирает коммитер).
// Канал закрывается при revoke/shutdown; буфер досчитывается до конца.
func (c *Consumer) runWorker(ctx context.Context, part int32, w *worker) error {
	for recs := range w.ch {
		consumed := make([]Consumed, 0, len(recs))
		var last *kgo.Record
		for _, r := range recs {
			ev, err := decodeRecord(r)
			if err != nil {
				// Битая запись пропускается (poison-запись): не останавливаем
				// партицию, ошибку считаем; до DLQ-роутинга — счётчик.
				c.decodeErrs.Add(1)
				continue
			}
			consumed = append(consumed, ev)
			last = r
		}
		if len(consumed) == 0 {
			continue
		}
		if err := c.opts.Handler(ctx, consumed); err != nil {
			return fmt.Errorf("consume: партиция %d: обработчик: %w", part, err)
		}
		c.procMu.Lock()
		if off, ok := c.procOff[part]; !ok || last.Offset > off {
			c.procOff[part] = last.Offset
			c.procEpo[part] = last.LeaderEpoch
		}
		c.procMu.Unlock()
	}
	return nil
}

// decodeRecord — decode проводной записи: JSON-обёртка события
// (формат produce.eventsJSON) + source из ключа партиции. Пустой ключ —
// ошибка decode: событий без source на проводе не существует (produce
// fail-closed на пустом source), значит это либо чужая запись, либо
// повреждение — в счётчик poison.
func decodeRecord(r *kgo.Record) (Consumed, error) {
	var wire wireEvent
	if err := json.Unmarshal(r.Value, &wire); err != nil {
		return Consumed{}, fmt.Errorf("decode: %w", err)
	}
	source := string(r.Key)
	if source == "" {
		return Consumed{}, fmt.Errorf("decode: запись без ключа (source)")
	}
	return Consumed{
		Source: source,
		Event: &eventpipev1.Event{
			Id:       wire.ID,
			Type:     wire.Type,
			Payload:  []byte(wire.Payload),
			Metadata: wire.Metadata,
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

// onAssigned — для каждой назначенной партиции создаётся ровно один
// воркер (горутина); их число равно размеру assignment и пересоздаётся
// на каждом rebalance.
func (c *Consumer) onAssigned(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
	c.mu.Lock()
	g, gctx := c.g, c.gctx
	if g == nil {
		c.mu.Unlock()
		return // assignment до Run: батчи отбрасываются и доедут позже
	}
	newWorkers := make(map[int32]*worker, len(parts))
	for _, ps := range parts {
		for _, p := range ps {
			w := &worker{ch: make(chan []*kgo.Record, workerBuf)}
			c.workers[p] = w
			newWorkers[p] = w
		}
	}
	c.mu.Unlock()
	for p, w := range newWorkers {
		c.g.Go(func() error { return c.runWorker(gctx, p, w) })
	}
}

// onRevoked / onLost — партиции уходят: воркеру закрывается канал,
// буфер досчитывается, errgroup дожидается завершения.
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

// closeWorkers — финальная остановка всех воркеров (после pollLoop).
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
func (c *Consumer) DecodeErrors() int64 {
	return c.decodeErrs.Load()
}
