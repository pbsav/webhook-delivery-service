package postgres

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestOpenRejectsInvalidDSNWithoutLeakingSecrets(t *testing.T) {
	pool, err := Open(context.Background(), "postgres://user:secret@localhost/db?connect_timeout=invalid", 2)
	if pool != nil {
		pool.Close()
		t.Fatal("invalid DSN returned a pool")
	}
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSafeConnectionError(t *testing.T) {
	const secret = "sensitive-password"
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"password", &pgconn.PgError{Code: "28P01", Message: secret, Detail: secret}, "authentication failed (SQLSTATE 28P01)"},
		{"authorization", &pgconn.PgError{Code: "28000", Message: secret}, "authentication failed (SQLSTATE 28000)"},
		{"missing database", &pgconn.PgError{Code: "3D000", Message: secret}, "database does not exist (SQLSTATE 3D000)"},
		{"capacity", &pgconn.PgError{Code: "53300", Message: secret}, "too many connections (SQLSTATE 53300)"},
		{"other SQLSTATE", &pgconn.PgError{Code: "57P03", Message: secret}, "PostgreSQL error (SQLSTATE 57P03)"},
		{"invalid SQLSTATE", &pgconn.PgError{Code: secret, Message: secret}, "PostgreSQL error"},
		{"invalid SQLSTATE characters", &pgconn.PgError{Code: "XX\n00", Message: secret}, "PostgreSQL error"},
		{"DNS", &net.DNSError{Err: secret, Name: secret}, "DNS resolution failed"},
		{"refused", &net.OpError{Op: secret, Net: "tcp", Err: syscall.ECONNREFUSED}, "connection refused"},
		{"timeout", &net.OpError{Op: secret, Err: os.ErrDeadlineExceeded}, "network timeout"},
		{"network", &net.OpError{Op: secret, Err: errors.New(secret)}, "network error"},
		{"TLS", x509.HostnameError{Host: secret}, "TLS certificate verification failed"},
		{"canceled", context.Canceled, "context canceled"},
		{"deadline", context.DeadlineExceeded, "context deadline exceeded"},
		{"unknown", errors.New(secret), "connection failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {

			err := safeConnectionError(fmt.Errorf("%s: %w", secret, tc.err))
			if err.Error() != tc.want || strings.Contains(err.Error(), secret) {
				t.Fatalf("unsafe or unexpected diagnostic: %v", err)
			}
			if errors.Is(tc.err, context.Canceled) && !errors.Is(err, context.Canceled) {
				t.Fatal("cancellation identity lost")
			}
			if errors.Is(tc.err, context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("deadline identity lost")
			}
		})
	}
}

func TestOpenIntegration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to test against a real PostgreSQL server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := Open(ctx, dsn, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}
