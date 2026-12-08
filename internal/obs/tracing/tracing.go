package tracing

import (
	"context"
	"errors"
	"os"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// Setup собирает TracerProvider с экспортом по OTLP/HTTP в Jaeger
// (all-in-one принимает OTLP на 4318). Endpoint берётся из env
// OTEL_EXPORTER_OTLP_ENDPOINT, по умолчанию localhost:4318.
// Провайдер глобален: otel.SetTracerProvider + propagator W3C.
//
// Примечание: otlptracehttp.WithEndpoint принимает только host:port.
// Значение env может прийти со схемой (http://…), поэтому схему снимаем —
// иначе она попадёт в имя хоста и экспорт упадёт с ошибкой вида
// «invalid port ":%2F%2Fjaeger:4318" after host».
func Setup(ctx context.Context, serviceName, version string) (*sdktrace.TracerProvider, error) {
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		endpoint = "localhost:4318"
	}
	endpoint = strings.TrimPrefix(endpoint, "http://")
	endpoint = strings.TrimPrefix(endpoint, "https://")

	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(endpoint),
		otlptracehttp.WithInsecure(), // Jaeger all-in-one в компоузе без TLS
	)
	if err != nil {
		return nil, err
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceVersion(version),
		),
	)
	if err != nil {
		return nil, errors.Join(errors.New("tracing: resource"), err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	return tp, nil
}

// Shutdown сбрасывает окно батчера и закрывает экспортёра. Ошибка
// экспорта при завершении не фатальна — логируется вызывающим.
func Shutdown(ctx context.Context, tp *sdktrace.TracerProvider) error {
	if tp == nil {
		return nil
	}
	return tp.Shutdown(ctx)
}
