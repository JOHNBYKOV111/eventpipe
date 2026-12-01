package produce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
)

// Ретраибельные: сеть недоступна / обрывы / таймауты.
func TestIsNetRetriable_Retriable(t *testing.T) {
	timeoutErr := &net.OpError{Op: "dial", Err: &net.DNSError{Err: "timeout", IsTimeout: true}}
	cases := []error{
		syscall.ECONNREFUSED,
		fmt.Errorf("dial: %w", syscall.ECONNREFUSED),
		syscall.ECONNRESET,
		syscall.EPIPE,
		io.EOF,
		io.ErrUnexpectedEOF,
		net.ErrClosed,
		timeoutErr, // net.Error с Timeout()
	}
	for _, err := range cases {
		if !isNetRetriable(err) {
			t.Fatalf("ожидается ретраибельность: %v", err)
		}
	}
}

// Неретраибельные: валидация, отсутствие топика, ошибки контекста, nil.
func TestIsNetRetriable_NonRetriable(t *testing.T) {
	cases := []error{
		nil,
		errors.New("payload too large"),
		errors.New("unknown topic"),
		context.Canceled,
		context.DeadlineExceeded,
		fmt.Errorf("wrapped: %w", context.Canceled),
	}
	for _, err := range cases {
		if isNetRetriable(err) {
			t.Fatalf("ожидается НЕретраибельность: %v", err)
		}
	}
}

// Неизвестная ошибка — fail-closed: не ретраим.
func TestIsNetRetriable_UnknownFailClosed(t *testing.T) {
	if isNetRetriable(errors.New("что-то неведомое")) {
		t.Fatal("неизвестная ошибка должна быть неретраибельной")
	}
}
