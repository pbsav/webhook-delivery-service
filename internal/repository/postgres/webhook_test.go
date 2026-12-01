package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

type errorRow struct{ err error }

func (r errorRow) Scan(...any) error { return r.err }

type stubDB struct {
	queryMany func(context.Context, string, ...any) (pgx.Rows, error)
	query     func(context.Context, string, ...any) pgx.Row
	exec      func(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func (db stubDB) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return db.queryMany(ctx, query, args...)
}

func (db stubDB) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return db.query(ctx, query, args...)
}
func (db stubDB) Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	return db.exec(ctx, query, args...)
}

const testID = "00000000-0000-0000-0000-000000000001"

func TestInvalidInputDoesNotReachDatabase(t *testing.T) {
	r := NewWebhookRepository(stubDB{}) // Обращение к БД здесь вызовет panic.
	ctx := context.Background()
	for _, input := range []domain.CreateWebhook{
		{},
		{IdempotencyKey: "key", URL: "https://example.com", Payload: []byte("bad JSON"), MaxAttempts: 1},
		{IdempotencyKey: "key", URL: "https://example.com", Payload: []byte{'"', 0xff, '"'}, MaxAttempts: 1},
		{IdempotencyKey: "key", URL: "https://example.com", Payload: []byte("{}"), MaxAttempts: 0},
	} {
		if _, err := r.Create(ctx, input); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatalf("got %v", err)
		}
	}
	checks := []func() error{
		func() error { _, err := r.GetByID(ctx, "bad-id"); return err },
		func() error { _, err := r.ClaimNext(ctx, 0); return err },
		func() error { _, err := r.ClaimNext(ctx, time.Nanosecond); return err },
		func() error { return r.MarkDelivered(ctx, testID, "bad-token") },
		func() error { return r.MarkFailed(ctx, "bad-id", testID, "failure") },
		func() error { _, err := r.ScheduleRetry(ctx, testID, testID, time.Time{}, "failure"); return err },
		func() error { _, err := r.RecoverExpired(ctx, 0); return err },
		func() error { _, err := r.RecoverExpired(ctx, 1001); return err },
	}
	for _, check := range checks {
		if err := check(); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatalf("got %v", err)
		}
	}
}

func TestEmptyResults(t *testing.T) {
	r := NewWebhookRepository(stubDB{
		query: func(context.Context, string, ...any) pgx.Row { return errorRow{pgx.ErrNoRows} },
		exec: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("UPDATE 0"), nil
		},
	})
	ctx := context.Background()
	if _, err := r.GetByID(ctx, testID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := r.ClaimNext(ctx, time.Second); !errors.Is(err, domain.ErrNoTask) {
		t.Fatal(err)
	}
	if err := r.MarkDelivered(ctx, testID, testID); !errors.Is(err, domain.ErrClaimLost) {
		t.Fatal(err)
	}
	if err := r.MarkFailed(ctx, testID, testID, "failure"); !errors.Is(err, domain.ErrClaimLost) {
		t.Fatal(err)
	}
	if _, err := r.ScheduleRetry(ctx, testID, testID, time.Now(), "failure"); !errors.Is(err, domain.ErrClaimLost) {
		t.Fatal(err)
	}
}

func TestDuplicateKeyMapping(t *testing.T) {
	for _, constraint := range []string{"webhooks_idempotency_key_unique", "webhooks_pkey"} {
		t.Run(constraint, func(t *testing.T) {
			cause := &pgconn.PgError{Code: "23505", ConstraintName: constraint, Detail: "sensitive input"}
			r := NewWebhookRepository(stubDB{query: func(context.Context, string, ...any) pgx.Row { return errorRow{cause} }})
			_, err := r.Create(context.Background(), domain.CreateWebhook{IdempotencyKey: "key", URL: "https://example.com", Payload: []byte("{}"), MaxAttempts: 1})
			if errors.Is(err, domain.ErrDuplicateKey) != (constraint == "webhooks_idempotency_key_unique") {
				t.Fatal(err)
			}
			if err == nil || strings.Contains(err.Error(), "sensitive input") {
				t.Fatalf("unsafe error: %v", err)
			}
		})
	}
}

func TestCancellationAndDatabaseCauseArePreserved(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := NewWebhookRepository(stubDB{query: func(got context.Context, _ string, _ ...any) pgx.Row {
		if got != ctx {
			t.Fatal("request context was replaced")
		}
		return errorRow{got.Err()}
	}})
	if _, err := r.GetByID(ctx, testID); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cause := &pgconn.PgError{Code: "23514", Detail: "sensitive input"}
	err := databaseError("operation", cause)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr != cause || strings.Contains(err.Error(), "sensitive input") {
		t.Fatal("cause or redaction lost")
	}
}
