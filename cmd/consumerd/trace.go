package main

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/johnbykov1989/eventpipe/internal/consume"
)

// traceStoreHandler — обёртка обработчика: спан store.batch на каждый
// батч, event_id — атрибутом по каждому событию. Вкладывается в спан
// consume.batch (контекст приходит от консюмера через headers) — так
// publish → consume → store собираются в один трейс.
func traceStoreHandler(inner consume.Handler) consume.Handler {
	tracer := otel.Tracer("eventpipe/consumerd")
	return func(ctx context.Context, events []consume.Consumed) error {
		ids := make([]string, 0, len(events))
		for _, e := range events {
			if e.Event != nil {
				ids = append(ids, e.Event.Id)
			}
		}
		ctx, span := tracer.Start(ctx, "store.batch",
			trace.WithAttributes(
				attribute.Int("events.count", len(events)),
				attribute.StringSlice("event.ids", ids),
			))
		defer span.End()

		if err := inner(ctx, events); err != nil {
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		return nil
	}
}
