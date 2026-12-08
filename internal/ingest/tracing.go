package ingest

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// metadataCarrier — TextMapCarrier поверх gRPC-metadata: traceparent
// между сервисами переносится в метаданных запроса.
type metadataCarrier metadata.MD

func (c metadataCarrier) Get(k string) string {
	if vs, ok := c[strings.ToLower(k)]; ok && len(vs) > 0 {
		return vs[0]
	}
	return ""
}

func (c metadataCarrier) Set(k, v string) {
	// входящий запрос только читается: заголовки не переписываются
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

func extractTraceMD(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, metadataCarrier(md))
}

// TraceUnaryInterceptor — span на каждый unary-запрос. Имя метода —
// из UnaryServerInfo; ошибка обработчика — error-статус на спане.
func TraceUnaryInterceptor() grpc.UnaryServerInterceptor {
	tracer := otel.Tracer("eventpipe/ingest")
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		ctx = extractTraceMD(ctx)
		ctx, span := tracer.Start(ctx, "ingest."+info.FullMethod,
			trace.WithAttributes(attribute.String("rpc.type", "unary")))
		defer span.End()

		resp, err := handler(ctx, req)
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		return resp, err
	}
}

// tracedStream — перекрывает Context: обработчик внутри стрима видит
// контекст со спаном запроса.
type tracedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *tracedStream) Context() context.Context { return s.ctx }

// TraceStreamInterceptor — span на каждый stream-запрос (PublishBatch
// идёт стримом), имя метода — атрибутом.
func TraceStreamInterceptor() grpc.StreamServerInterceptor {
	tracer := otel.Tracer("eventpipe/ingest")
	return func(
		srv interface{},
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx := extractTraceMD(ss.Context())
		ctx, span := tracer.Start(ctx, "ingest.stream",
			trace.WithAttributes(attribute.String("rpc.method", info.FullMethod)))
		defer span.End()

		err := handler(srv, &tracedStream{ServerStream: ss, ctx: ctx})
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
		}
		return err
	}
}
