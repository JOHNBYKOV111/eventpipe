// obs.go — наблюдаемость consumerd (П24).
//
// Лаг-опрос: ep_consumer_lag = Σ(end − committed), при отсутствии
// коммитов группы — Σ(end − start); ep_dlq_lag = Σ(end − start).
// Интервал — константа в коде (решение П24: не в конфиге, YAGNI).
// Ошибка poll'а не сбрасывает gauge: держим последнее удачное значение
// и логируем Warn — нет «флапа» в ноль на транзиентной ошибке.
//
// Швы (правило 2): consume не знает о метриках. dlqCountWriter
// оборачивает consume.DLQWriter (инкремент ep_dlq_total по подтверждённой
// записи), observeStoreBatch оборачивает consume.Handler (замер
// ep_store_batch_size по фактическому размеру батча партиции).
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/johnbykov1989/eventpipe/internal/consume"
	"github.com/johnbykov1989/eventpipe/internal/obs/metrics"
)

// lagPollInterval — период опроса лагов (решение П24: константа в коде,
// не в конфиге — YAGNI).
const lagPollInterval = 5 * time.Second

// dlqCountWriter — шов-обёртка consume.DLQWriter: инкремент ep_dlq_total
// только по подтверждённой записи в DLQ (err == nil), без правки consume.
type dlqCountWriter struct {
	inner consume.DLQWriter
	c     *metrics.DLQCounter
}

func (w dlqCountWriter) Write(ctx context.Context, payload []byte, cause consume.DLQCause) error {
	err := w.inner.Write(ctx, payload, cause)
	if err == nil {
		w.c.Inc()
	}
	return err
}

// observeStoreBatch — шов-обёртка consume.Handler. consume.Handler —
// тип-функция, поэтому обёртка — замыкание: замер размера батча перед
// передачей внутреннему обработчику, без правки consume.
func observeStoreBatch(h *metrics.StoreBatchSize, inner consume.Handler) consume.Handler {
	return func(ctx context.Context, events []consume.Consumed) error {
		h.Observe(float64(len(events)))
		return inner(ctx, events)
	}
}

// lagPoller — фоновый опрос лагов поверх admin-клиента (kadm.NewClient
// переиспользует kgo-клиент DLQ, второй клиент не создаётся).
type lagPoller struct {
	adm      *kadm.Client
	topic    string
	group    string
	dlqTopic string

	consumerLag *metrics.LagGauge
	dlqLag      *metrics.LagGauge

	logger *slog.Logger
}

func newLagPoller(cl *kgo.Client, topic, group, dlqTopic string, consumerLag, dlqLag *metrics.LagGauge, logger *slog.Logger) *lagPoller {
	return &lagPoller{
		adm:         kadm.NewClient(cl),
		topic:       topic,
		group:       group,
		dlqTopic:    dlqTopic,
		consumerLag: consumerLag,
		dlqLag:      dlqLag,
		logger:      logger,
	}
}

// Run — первый poll сразу, далее по тикеру; выход по ctx.
func (p *lagPoller) Run(ctx context.Context) {
	p.poll(ctx)
	ticker := time.NewTicker(lagPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.poll(ctx)
		}
	}
}

// poll — один опрос: end/start offsets обоих топиков + коммиты группы.
// FetchOffsets по ещё не созданной группе — не сбой: committed пустой,
// лаг считается от start-оффсетов.
func (p *lagPoller) poll(ctx context.Context) {
	ends, err := p.adm.ListEndOffsets(ctx, p.topic, p.dlqTopic)
	if err != nil {
		p.logger.Warn("lag poll: list end offsets", "err", err)
		return
	}
	starts, err := p.adm.ListStartOffsets(ctx, p.topic, p.dlqTopic)
	if err != nil {
		p.logger.Warn("lag poll: list start offsets", "err", err)
		return
	}

	committed, ferr := p.adm.FetchOffsets(ctx, p.group)
	if ferr != nil {
		committed = kadm.OffsetResponses{}
	}

	endOf := map[int32]int64{}
	startOf := map[int32]int64{}
	dlqEndOf := map[int32]int64{}
	dlqStartOf := map[int32]int64{}
	for topicName, parts := range ends {
		for part, o := range parts {
			if o.Err != nil {
				continue
			}
			switch topicName {
			case p.topic:
				endOf[part] = o.Offset
			case p.dlqTopic:
				dlqEndOf[part] = o.Offset
			}
		}
	}
	for topicName, parts := range starts {
		for part, o := range parts {
			if o.Err != nil {
				continue
			}
			switch topicName {
			case p.topic:
				startOf[part] = o.Offset
			case p.dlqTopic:
				dlqStartOf[part] = o.Offset
			}
		}
	}
	committedOf := map[int32]int64{}
	if parts, ok := committed[p.topic]; ok {
		for part, c := range parts {
			if c.Err != nil {
				continue
			}
			committedOf[part] = c.At
		}
	}

	cons := int64(0)
	for part, end := range endOf {
		start := startOf[part]
		if committed, ok := committedOf[part]; ok {
			start = committed
		}
		if d := end - start; d > 0 {
			cons += d
		}
	}

	dlq := int64(0)
	for part, end := range dlqEndOf {
		if d := end - dlqStartOf[part]; d > 0 {
			dlq += d
		}
	}

	p.consumerLag.Set(cons)
	p.dlqLag.Set(dlq)
}
