package produce

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
)

// isNetRetriable решает, стоит ли повторять попытку публикации после ошибки.
// Ретраибельное: сеть недоступна, таймаут, обрыв соединения, перегрузка брокера.
// Не ретраибельное: ошибки валидации, отсутствие топика, ошибки контекста
// (их Policy отфильтрует сама), всё неизвестное — считаем неретраибельным
// (fail-closed: лучше упасть в DLQ, чем бесконечно повторять).
func isNetRetriable(err error) bool {
	if err == nil {
		return false
	}

	// Ошибки контекста — первым делом: context.DeadlineExceeded формально
	// реализует net.Error (Timeout() == true), но ретраить мёртвый дедлайн
	// нельзя ни в каком случае.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	// Обёрнутые ошибки распаковываем через errors.Is/As — этим же занят Policy,
	// но здесь нужен доступ к типовому значению, поэтому классифицируем сами.
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		// Timeout — ретраибелен всегда (dial, write, read).
		return true
	}

	// Известные ретраибельные сентинелы и системные ошибки.
	switch {
	case errors.Is(err, syscall.ECONNREFUSED), // брокер не слушает порт (docker stop)
		errors.Is(err, syscall.ECONNRESET), // разрыв посреди publish
		errors.Is(err, syscall.EPIPE),      // запись в закрытый сокет
		errors.Is(err, syscall.EHOSTUNREACH),
		errors.Is(err, syscall.ENETUNREACH),
		errors.Is(err, io.EOF), // соединение закрыто peers'ом
		errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, net.ErrClosed):
		return true
	}

	return false
}
