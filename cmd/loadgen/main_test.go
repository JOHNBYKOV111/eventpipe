package main_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/johnbykov1989/eventpipe/internal/loadgen"
)

func TestBuildPublishRequest(t *testing.T) {
	t.Parallel()

	now := time.Now().UnixMilli()
	req, err := loadgen.BuildPublishRequest(now, 42)
	if err != nil {
		t.Fatalf("BuildPublishRequest: %v", err)
	}

	ev := req.GetEvent()
	if ev == nil {
		t.Fatal("событие не задано")
	}

	wantID := fmt.Sprintf("evt-load-%d-%d", now, 42)
	if ev.GetId() != wantID {
		t.Fatalf("id: получено %q, ожидается %q", ev.GetId(), wantID)
	}
	if !strings.HasPrefix(ev.GetType(), "loadgen.tick.") {
		t.Fatalf("type: получено %q, ожидается префикс loadgen.tick.", ev.GetType())
	}
	src, err := strconv.Atoi(strings.TrimPrefix(ev.GetType(), "loadgen.tick."))
	if err != nil || src < 0 || src >= 32 {
		t.Fatalf("type: индекс источника %q вне диапазона 0..31", ev.GetType())
	}
	wantPayload := fmt.Sprintf(`{"seq":%d}`, 42)
	if string(ev.GetPayload()) != wantPayload {
		t.Fatalf("payload: получено %q, ожидается %q", ev.GetPayload(), wantPayload)
	}
}

func TestBuildPublishRequestIDUniquePerRun(t *testing.T) {
	t.Parallel()

	// id двух вызовов с разными метками времени не совпадают — повторный
	// прогон loadgen не создаёт события с тем же ключом идемпотентности.
	now := time.Now().UnixMilli()
	a, err := loadgen.BuildPublishRequest(now, 0)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	b, err := loadgen.BuildPublishRequest(now+1, 0)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if a.GetEvent().GetId() == b.GetEvent().GetId() {
		t.Fatalf("id повторились: %q", a.GetEvent().GetId())
	}
}

func TestRunCountsPublished(t *testing.T) {
	t.Parallel()

	// PublishFn — шов запуска: Run считает через него опубликованные события.
	// Здесь шов закрывается реальным счётчиком, в П4/П5 на его место встаёт
	// настоящий gRPC-клиент против ingestd — моки не нужны нигде.
	var calls int
	buf := &bytes.Buffer{}
	logger := slog.New(slog.NewJSONHandler(buf, nil))

	published, err := loadgen.Run(t.Context(), loadgen.RunOptions{
		Count:     5,
		Logger:    logger,
		PublishFn: func(_ int) error { calls++; return nil },
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if published != 5 || calls != 5 {
		t.Fatalf("опубликовано %d, вызовов %d, ожидается 5/5", published, calls)
	}
}

func TestRunStopsOnPublishError(t *testing.T) {
	t.Parallel()

	var calls int
	published, err := loadgen.Run(t.Context(), loadgen.RunOptions{
		Count: 5,
		PublishFn: func(i int) error {
			calls++
			if i == 2 {
				return fmt.Errorf("kafka недоступна")
			}
			return nil
		},
	})
	if err == nil {
		t.Fatal("ожидается ошибка публикации")
	}
	if published != 2 || calls != 3 {
		t.Fatalf("опубликовано %d, вызовов %d, ожидается 2/3", published, calls)
	}
}
