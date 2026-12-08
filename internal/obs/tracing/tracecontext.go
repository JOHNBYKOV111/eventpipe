package tracing

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// TraceparentHeader — заголовок W3C Trace Context, через который контекст
// летит в Kafka: producer пишет его в headers, консюмер восстанавливает —
// так спаны publish → consume оказываются в одном трейсе.
const TraceparentHeader = "traceparent"

// InjectTrace записывает активный контекст в набор Kafka-заголовков.
func InjectTrace(ctx context.Context, headers map[string][]byte) map[string][]byte {
	if headers == nil {
		headers = make(map[string][]byte, 1)
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if v := carrier.Get(TraceparentHeader); v != "" {
		headers[TraceparentHeader] = []byte(v)
	}
	return headers
}

// ExtractTrace восстанавливает контекст из Kafka-заголовков. Если
// заголовка нет — контекст не трогается: спан станет корнем.
func ExtractTrace(ctx context.Context, headers map[string][]byte) context.Context {
	carrier := propagation.MapCarrier{}
	if headers != nil {
		if v, ok := headers[TraceparentHeader]; ok {
			carrier.Set(TraceparentHeader, string(v))
		}
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
