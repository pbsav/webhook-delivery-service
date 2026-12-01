package postgres

import (
	"errors"
	"syscall"
)

func isConnectionRefused(err error) bool {
	// В syscall нет экспортированной константы WSAECONNREFUSED.
	const wsaConnectionRefused = syscall.Errno(10061)
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, wsaConnectionRefused)
}
