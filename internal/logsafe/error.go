package logsafe

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Текст ошибки не пишем: в нём могут быть пароль, URL или payload.
func Error(err error) slog.Attr {
	kind := "unknown"
	state := ""
	var pgErr *pgconn.PgError
	var dnsErr *net.DNSError
	var netErr net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "timeout"
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	case errors.As(err, &pgErr):
		kind = "database"
		if validSQLState(pgErr.Code) {
			state = pgErr.Code
			switch state {
			case "42501":
				kind = "permission_denied"
			case "42P01", "42703", "3F000":
				kind = "schema"
			case "40P01":
				kind = "deadlock"
			case "40001":
				kind = "serialization"
			default:
				if strings.HasPrefix(state, "08") {
					kind = "connection"
				}
			}
		}
	case errors.As(err, &dnsErr):
		kind = "dns"
	case errors.As(err, &netErr):
		kind = "network"
		if netErr.Timeout() {
			kind = "timeout"
		}
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		kind = "connection"
	}
	attrs := []slog.Attr{slog.String("kind", kind)}
	if state != "" {
		attrs = append(attrs, slog.String("sqlstate", state))
	}
	return slog.Attr{Key: "error", Value: slog.GroupValue(attrs...)}
}

func validSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for _, c := range code {
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	return true
}
