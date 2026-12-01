package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const insertWebhook = `INSERT INTO webhooks (idempotency_key, url, payload)
	VALUES ('event-1', 'https://example.com/webhook', '{"event":"created"}')`

func TestWebhookMigration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to test migrations against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		// В ошибке драйвера может оказаться пароль из строки подключения.
		t.Fatal("cannot connect to test PostgreSQL; check TEST_DATABASE_URL and server availability")
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	})
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	schema := "webhook_test_" + hex.EncodeToString(random[:])
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+quotedSchema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// После прерванной миграции транзакция может остаться открытой.
		_, _ = conn.Exec(cleanupCtx, "ROLLBACK")
		if _, err := conn.Exec(cleanupCtx, "DROP SCHEMA "+quotedSchema+" CASCADE"); err != nil {
			t.Errorf("remove test schema %s: %v", schema, err)
		}
	})
	if _, err := conn.Exec(ctx, "SELECT set_config('search_path', $1, false)", schema+", pg_catalog"); err != nil {
		t.Fatal(err)
	}
	up := readMigration(t, "000001_create_webhooks.up.sql")
	down := readMigration(t, "000001_create_webhooks.down.sql")
	applyMigration(t, ctx, conn, up)
	applyMigration(t, ctx, conn, readMigration(t, "000002_delivery_attempts.up.sql"))
	applyMigration(t, ctx, conn, readMigration(t, "000003_manual_retries.up.sql"))

	t.Run("defaults", func(t *testing.T) {
		tx := beginTestTx(t, ctx, conn)
		var id, status string
		var attempts, maxAttempts int
		var created, updated, due time.Time
		var noClaim, noDelivery bool
		err := tx.QueryRow(ctx, insertWebhook+` RETURNING id::text, status, attempts, max_attempts,
			created_at, updated_at, next_retry_at,
			locked_until IS NULL AND claim_token IS NULL, delivered_at IS NULL`).Scan(
			&id, &status, &attempts, &maxAttempts, &created, &updated, &due, &noClaim, &noDelivery)
		if err != nil {
			t.Fatal(err)
		}
		if len(id) != 36 || status != "pending" || attempts != 0 || maxAttempts != 5 ||
			created.IsZero() || !created.Equal(updated) || !created.Equal(due) || !noClaim || !noDelivery {
			t.Fatal("unexpected webhook defaults")
		}
	})

	for _, tc := range []struct{ name, update string }{
		{"retry", "attempts=1, next_retry_at=now()+interval '1 minute'"},
		{"processing", "status='processing', attempts=1, locked_until=now()+interval '1 minute', claim_token=gen_random_uuid()"},
		{"expired claim", "status='processing', attempts=1, locked_until=now()-interval '1 minute', claim_token=gen_random_uuid()"},
		{"delivered", "status='delivered', attempts=1, delivered_at=now()"},
		{"permanent failure", "status='failed', attempts=1, last_error='permanent failure'"},
		{"exhausted failure", "status='failed', attempts=max_attempts"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := beginTestTx(t, ctx, conn)
			if _, err := tx.Exec(ctx, insertWebhook); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "UPDATE webhooks SET "+tc.update); err != nil {
				t.Fatal(err)
			}
		})
	}

	for _, tc := range []struct{ name, update, code string }{
		{"blank key", "idempotency_key='   '", "23514"},
		{"blank URL", "url='   '", "23514"},
		{"unknown status", "status='retry'", "23514"},
		{"negative attempts", "attempts=-1", "23514"},
		{"nonpositive limit", "max_attempts=0", "23514"},
		{"attempt overflow", "attempts=max_attempts+1", "23514"},
		{"exhausted pending", "attempts=max_attempts", "23514"},
		{"processing without claim", "status='processing', attempts=1", "23514"},
		{"processing without token", "status='processing', attempts=1, locked_until=now()", "23514"},
		{"processing without lease", "status='processing', attempts=1, claim_token=gen_random_uuid()", "23514"},
		{"processing without attempt", "status='processing', locked_until=now(), claim_token=gen_random_uuid()", "23514"},
		{"pending with claim", "locked_until=now(), claim_token=gen_random_uuid()", "23514"},
		{"delivered without date", "status='delivered', attempts=1", "23514"},
		{"pending with delivery date", "delivered_at=now()", "23514"},
		{"failed with claim", "status='failed', attempts=1, locked_until=now(), claim_token=gen_random_uuid()", "23514"},
		{"failed without attempt", "status='failed'", "23514"},
		{"missing key", "idempotency_key=NULL", "23502"},
		{"missing payload", "payload=NULL", "23502"},
		{"invalid JSON", "payload='invalid-json'::jsonb", "22P02"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := beginTestTx(t, ctx, conn)
			if _, err := tx.Exec(ctx, insertWebhook); err != nil {
				t.Fatal(err)
			}
			_, err := tx.Exec(ctx, "UPDATE webhooks SET "+tc.update)
			assertSQLState(t, err, tc.code)
		})
	}

	t.Run("idempotency uniqueness", func(t *testing.T) {
		tx := beginTestTx(t, ctx, conn)
		if _, err := tx.Exec(ctx, insertWebhook); err != nil {
			t.Fatal(err)
		}
		_, err := tx.Exec(ctx, insertWebhook)
		assertSQLState(t, err, "23505")
	})
	t.Run("queue indexes", func(t *testing.T) {
		for _, tc := range []struct{ name, predicate, columns string }{
			{"webhooks_pending_due_idx", "pending", "(next_retry_at, created_at, id)"},
			{"webhooks_processing_expired_idx", "processing", "(locked_until, id)"},
		} {
			var definition string
			if err := conn.QueryRow(ctx, `SELECT indexdef FROM pg_indexes WHERE schemaname=$1 AND indexname=$2`, schema, tc.name).Scan(&definition); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(definition, "WHERE") || !strings.Contains(definition, tc.predicate) || !strings.Contains(definition, tc.columns) {
				t.Fatalf("unexpected index definition: %s", definition)
			}
		}
	})
	t.Run("down and reapply", func(t *testing.T) {
		applyMigration(t, ctx, conn, readMigration(t, "000003_manual_retries.down.sql"))
		applyMigration(t, ctx, conn, readMigration(t, "000002_delivery_attempts.down.sql"))
		applyMigration(t, ctx, conn, down)
		var removed bool
		if err := conn.QueryRow(ctx, "SELECT to_regclass($1) IS NULL", schema+".webhooks").Scan(&removed); err != nil {
			t.Fatal(err)
		}
		if !removed {
			t.Fatal("down migration did not remove webhooks")
		}
		applyMigration(t, ctx, conn, up)
		applyMigration(t, ctx, conn, readMigration(t, "000002_delivery_attempts.up.sql"))
		applyMigration(t, ctx, conn, readMigration(t, "000003_manual_retries.up.sql"))
		if _, err := conn.Exec(ctx, insertWebhook); err != nil {
			t.Fatal(err)
		}
	})
}

func beginTestTx(t *testing.T, ctx context.Context, conn *pgx.Conn) pgx.Tx {
	t.Helper()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tx.Rollback(rollbackCtx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Errorf("rollback test transaction: %v", err)
		}
	})
	return tx
}

func readMigration(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "migrations", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func applyMigration(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string) {
	t.Helper()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatal(err)
	}
}

func assertSQLState(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("expected SQLSTATE %s, got %v", code, err)
	}
}
