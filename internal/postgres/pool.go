package postgres

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Open(ctx context.Context, databaseURL string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		// Ошибка разбора может содержать строку подключения с паролем.
		return nil, errors.New("invalid DATABASE_URL")
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL pool: %w", safeConnectionError(err))
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()

		if ctx.Err() != nil {
			return nil, fmt.Errorf("connect to PostgreSQL: %w", ctx.Err())
		}
		return nil, fmt.Errorf("connect to PostgreSQL: %w", safeConnectionError(err))
	}
	return pool, nil
}

// В логах оставляем категорию и SQLSTATE: текст ошибки БД может содержать секреты.
func safeConnectionError(err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		kind := "PostgreSQL error"
		switch pgErr.Code {
		case "28P01", "28000":
			kind = "authentication failed"
		case "3D000":
			kind = "database does not exist"
		case "53300":
			kind = "too many connections"
		}
		if validSQLState(pgErr.Code) {
			return fmt.Errorf("%s (SQLSTATE %s)", kind, pgErr.Code)
		}
		return errors.New(kind)
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return errors.New("DNS resolution failed")
	}
	if isConnectionRefused(err) {
		return errors.New("connection refused")
	}
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameError x509.HostnameError
	var invalidCertificate x509.CertificateInvalidError
	if errors.As(err, &unknownAuthority) || errors.As(err, &hostnameError) || errors.As(err, &invalidCertificate) {
		return errors.New("TLS certificate verification failed")
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return errors.New("network timeout")
		}
		return errors.New("network error")
	}
	return errors.New("connection failed")
}

func validSQLState(code string) bool {
	if len(code) != 5 {
		return false
	}
	for _, char := range code {
		if !(char >= '0' && char <= '9' || char >= 'A' && char <= 'Z') {
			return false
		}
	}
	return true
}
