// Package ingest — gRPC-сервер ингеста событий.
package ingest

import (
	"context"
	"crypto/subtle"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// metadataAuthorization — стандартное имя gRPC-метадаты для авторизации.
	metadataAuthorization = "authorization"

	// authSchemePrefix — префикс схемы в значении метадаты.
	authSchemePrefix = "Bearer "

	// keyPrefix — обязательный префикс самого ключа ("epk-...").
	keyPrefix = "epk-"

	// unauthenticatedMsg — единый текст ошибки.
	unauthenticatedMsg = "unauthenticated"
)

// Authenticator проверяет Bearer-ключи входящих gRPC-запросов.
type Authenticator struct {
	devKey string
}

// NewAuthenticator создаёт Authenticator с dev-ключом из конфига.
func NewAuthenticator(devKey string) (*Authenticator, error) {
	devKey = strings.TrimSpace(devKey)
	if devKey == "" {
		return nil, status.Error(codes.Internal, "config: auth.dev_key is empty")
	}
	if !strings.HasPrefix(devKey, keyPrefix) || len(devKey) <= len(keyPrefix) {
		return nil, status.Error(codes.Internal, "config: auth.dev_key must start with \"epk-\"")
	}
	return &Authenticator{devKey: devKey}, nil
}

// authorize — единая точка проверки. Возвращает nil, если запрос допущен.
func (a *Authenticator) authorize(ctx context.Context) error {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, unauthenticatedMsg)
	}

	values := md.Get(metadataAuthorization)
	if len(values) == 0 {
		return status.Error(codes.Unauthenticated, unauthenticatedMsg)
	}

	raw := values[0]
	if !strings.HasPrefix(raw, authSchemePrefix) {
		return status.Error(codes.Unauthenticated, unauthenticatedMsg)
	}

	presented := raw[len(authSchemePrefix):]

	if !strings.HasPrefix(presented, keyPrefix) {
		return status.Error(codes.Unauthenticated, unauthenticatedMsg)
	}

	// Сравниваем в константное время.
	if subtle.ConstantTimeCompare([]byte(presented), []byte(a.devKey)) != 1 {
		return status.Error(codes.Unauthenticated, unauthenticatedMsg)
	}

	return nil
}

// UnaryServerInterceptor — серверный unary-интерсептор.
func (a *Authenticator) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if err := a.authorize(ctx); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// StreamServerInterceptor — серверный stream-интерсептор.
func (a *Authenticator) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if err := a.authorize(ss.Context()); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}
