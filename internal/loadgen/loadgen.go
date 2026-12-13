// Пакет loadgen — генератор нагрузки для разработки и ручных проверок.
// Логика вынесена из main.go, чтобы её можно было тестировать реальными
// прогонами без моков: шов PublishFn в тестах закрывается счётчиком,
// в бою — настоящим gRPC-клиентом.
package loadgen

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventpipev1 "github.com/johnbykov1989/eventpipe/internal/eventpipev1"
)

// numSources — число виртуальных «источников» нагрузки. Тип события
// (он же ключ партиции в продюсере П7) меняется по кругу seq%numSources:
// 32 ключа хешируются по всем партициям, а порядок внутри одного
// источника сохраняется — семантика П7 не ломается. 32 кратно
// дефолтному батчу 100, распределение по батчам ровное.
const numSources = 32

// BuildPublishRequest собирает запрос публикации с уникальным id
// в пределах прогона: id включает метку времени и порядковый номер.
// OccurredAt — момент сборки события: по нему в БД считается
// сквозная латентность (created_at - occurred_at) для П-метрики p99 ≤ 2 с.
func BuildPublishRequest(unixMilli, seq int64) (*eventpipev1.PublishRequest, error) {
	ev := &eventpipev1.Event{
		Id:         fmt.Sprintf("evt-load-%d-%d", unixMilli, seq),
		Type:       fmt.Sprintf("loadgen.tick.%d", seq%numSources),
		OccurredAt: timestamppb.New(time.Now().UTC()),
		Payload:    []byte(fmt.Sprintf(`{"seq":%d}`, seq)),
	}
	if err := eventpipev1.ValidateEvent(ev); err != nil {
		return nil, fmt.Errorf("loadgen: событие не прошло валидацию: %w", err)
	}
	return &eventpipev1.PublishRequest{Event: ev}, nil
}

// RunOptions — параметры прогона.
type RunOptions struct {
	// Count — сколько событий опубликовать.
	Count int
	// Logger — куда писать прогресс; nil допустим, тогда лог молчит.
	Logger *slog.Logger
	// PublishFn — шов публикации: вызывается для каждого события,
	// возвращает ошибку, чтобы прервать прогон.
	PublishFn func(seq int) error
}

// Run публикует Count событий через PublishFn и возвращает число
// успешно опубликованных. Первая ошибка останавливает прогон.
func Run(ctx context.Context, opts RunOptions) (int, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(discard{}, nil))
	}

	published := 0
	for seq := 0; seq < opts.Count; seq++ {
		if err := ctx.Err(); err != nil {
			return published, fmt.Errorf("loadgen: контекст: %w", err)
		}
		if err := opts.PublishFn(seq); err != nil {
			return published, fmt.Errorf("loadgen: publish seq=%d: %w", seq, err)
		}
		published++
		logger.Info("loadgen: ok", "seq", seq)
	}
	return published, nil
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
