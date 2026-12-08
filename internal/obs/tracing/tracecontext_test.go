package tracing

// П25: юнит чистой логики связки (правило 2): InjectTrace кладёт
// traceparent в map-headers, ExtractTrace восстанавливает контекст —
// дочерний спан попадает в трейс исходного спана (совпадение traceID).
// Без заголовка — корневой спан (новый traceID). Провайдер — локальный
// SDK без экспортёра: спаны не экспортируются (сети нет), SpanContext
// валиден.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// newTestProvider — локальный SDK-провайдер на время теста: у no-op
// провайдера SpanContext невалиден (нулевой traceID) — связку не проверить.
func newTestProvider(t *testing.T) {
	t.Helper()
	tp := sdktrace.NewTracerProvider()
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
		_ = tp.Shutdown(context.Background())
	})
}

func TestInjectExtractRoundtrip(t *testing.T) {
	newTestProvider(t)
	tracer := otel.Tracer("tracecontext_test")

	ctx, root := tracer.Start(context.Background(), "root")
	defer root.End()
	rootCtx := root.SpanContext()
	require.True(t, rootCtx.IsValid())

	headers := InjectTrace(ctx, map[string][]byte{})
	require.NotEmpty(t, headers[TraceparentHeader], "traceparent обязан появиться в headers")

	restored := ExtractTrace(context.Background(), headers)
	_, child := tracer.Start(restored, "child")
	defer child.End()

	require.Equal(t, rootCtx.TraceID(), child.SpanContext().TraceID(),
		"дочерний спан обязан быть в трейсе исходного спана")
}

func TestExtractWithoutHeaderIsRoot(t *testing.T) {
	newTestProvider(t)
	tracer := otel.Tracer("tracecontext_test")

	_, root := tracer.Start(context.Background(), "root")
	defer root.End()
	require.True(t, root.SpanContext().IsValid())

	restored := ExtractTrace(context.Background(), map[string][]byte{})
	_, orphan := tracer.Start(restored, "orphan")
	defer orphan.End()

	require.NotEqual(t, root.SpanContext().TraceID(), orphan.SpanContext().TraceID(),
		"без traceparent спан обязан быть корневым (новый трейс)")
}
