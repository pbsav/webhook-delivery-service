package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/handler"
	"github.com/pbsav/webhook-delivery-service/internal/service"
	"github.com/pbsav/webhook-delivery-service/internal/worker"
)

func testRepository(t *testing.T) (*WebhookRepository, *pgxpool.Pool, context.Context) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to test repository against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("cannot connect to test PostgreSQL; check TEST_DATABASE_URL")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Close(ctx)
	})
	var suffix [12]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	schema := "webhook_repo_" + hex.EncodeToString(suffix[:])
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("cleanup test schema: %v", err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid TEST_DATABASE_URL")
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",pg_catalog"
	cfg.MaxConns = 8
	cfg.MinConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("cannot create test pool")
	}
	t.Cleanup(pool.Close) // Runs before dropping the schema or closing admin.
	up, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "000001_create_webhooks.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(up)); err != nil {
		t.Fatal(err)
	}
	up, err = os.ReadFile(filepath.Join("..", "..", "..", "migrations", "000002_delivery_attempts.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(up)); err != nil {
		t.Fatal(err)
	}
	up, err = os.ReadFile(filepath.Join("..", "..", "..", "migrations", "000003_manual_retries.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(up)); err != nil {
		t.Fatal(err)
	}
	return NewWebhookRepository(pool), pool, ctx
}

func TestInvalidUTF8APIIntegration(t *testing.T) {
	r, pool, _ := testRepository(t)
	svc, err := service.NewWebhookService(r, []string{"http://receiver:8081/events"})
	if err != nil {
		t.Fatal(err)
	}
	h := handler.NewWebhookHandler(svc, slog.New(slog.NewTextHandler(io.Discard, nil)))
	body := `{"url":"http://receiver:8081/events","payload":"` + string([]byte{0xff}) + `"}`
	request := httptest.NewRequest("POST", "/api/v1/webhooks", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "invalid-utf8")
	response := httptest.NewRecorder()
	h.Create(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("got HTTP %d: %s", response.Code, response.Body)
	}
	var count int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM webhooks").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("invalid UTF-8 payload was persisted")
	}
}

func TestQueueSnapshotIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	empty, err := r.QueueSnapshot(ctx)
	if err != nil || empty != (domain.QueueSnapshot{}) {
		t.Fatalf("empty snapshot=%+v err=%v", empty, err)
	}
	for _, key := range []string{"due", "future", "active", "expired", "delivered", "failed"} {
		createTask(t, ctx, r, key, 5)
	}
	for _, query := range []string{
		`UPDATE webhooks SET next_retry_at=statement_timestamp()-interval '10 seconds' WHERE idempotency_key='due'`,
		`UPDATE webhooks SET next_retry_at=statement_timestamp()+interval '1 hour' WHERE idempotency_key='future'`,
		`UPDATE webhooks SET status='processing',attempts=1,claim_token=gen_random_uuid(),locked_until=statement_timestamp()+interval '1 hour' WHERE idempotency_key='active'`,
		`UPDATE webhooks SET status='processing',attempts=1,claim_token=gen_random_uuid(),locked_until=statement_timestamp()-interval '1 second' WHERE idempotency_key='expired'`,
		`UPDATE webhooks SET status='delivered',attempts=1,delivered_at=statement_timestamp() WHERE idempotency_key='delivered'`,
		`UPDATE webhooks SET status='failed',attempts=1 WHERE idempotency_key='failed'`,
	} {
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.QueueSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Pending != 2 || got.Processing != 2 || got.Delivered != 1 || got.Failed != 1 || got.Due != 1 || got.ExpiredClaims != 1 || got.OldestDueAgeSeconds < 10 || got.OldestDueAgeSeconds > 30 {
		t.Fatalf("snapshot=%+v", got)
	}
}

func TestWorkersDeliverWithPostgresIntegration(t *testing.T) {
	repo, _, ctx := testRepository(t)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Webhook-ID") == "" {
			t.Error("missing stable event ID")
		}
		if requests.Add(1) <= 2 {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	}))
	defer server.Close()
	sender, err := worker.NewHTTPSender([]string{server.URL}, []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	task, err := repo.Create(ctx, domain.CreateWebhook{IdempotencyKey: "retry-flow", URL: server.URL, Payload: []byte(`{"event":"created"}`), MaxAttempts: 5})
	if err != nil {
		t.Fatal(err)
	}
	workers, err := worker.NewPool(repo, sender, worker.Config{Count: 2, PollInterval: 5 * time.Millisecond, ClaimLease: 5 * time.Second, RequestTimeout: time.Second, DBTimeout: time.Second, RecoveryInterval: time.Second, RecoveryBatch: 10, Retry: worker.RetryPolicy{Base: 10 * time.Millisecond, Max: 20 * time.Millisecond}}, slog.New(slog.NewJSONHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); workers.Run(runCtx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("workers did not stop")
		}
	}()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatal("delivery did not reach delivered state")
		case <-ticker.C:
			got, err := repo.GetByID(ctx, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Status == domain.StatusDelivered {
				if got.Attempts != 3 || requests.Load() != 3 || got.LastError != nil {
					t.Fatal("incorrect persisted retry result")
				}
				return
			}
		}
	}
}

func TestRepositoryReplayAndListIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	input := domain.CreateWebhook{IdempotencyKey: "precise-json", URL: "http://receiver:8081/events", Payload: []byte(`{"b":2,"a":9007199254740993}`), MaxAttempts: 5}
	first, err := r.Create(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	input.Payload = []byte(`{ "a":9007199254740993.0, "b":2.0 }`)
	replay, err := r.FindReplay(ctx, input)
	if err != nil || replay.ID != first.ID {
		t.Fatalf("equivalent JSON did not match: %v", err)
	}
	input.Payload = []byte(`{"a":9007199254740992,"b":2}`)
	if _, err := r.FindReplay(ctx, input); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("different number: %v", err)
	}
	input.Payload = first.Payload
	input.URL = "http://receiver:8081/other"
	if _, err := r.FindReplay(ctx, input); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("different URL: %v", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE webhooks SET created_at=statement_timestamp()-interval '1 hour' WHERE id=$1::uuid", first.ID); err != nil {
		t.Fatal(err)
	}
	second := createTask(t, ctx, r, "second", 3)
	page, err := r.List(ctx, 1, 0)
	if err != nil || len(page) != 1 || page[0].ID != second.ID {
		t.Fatalf("first page: %v", err)
	}
	page, err = r.List(ctx, 1, 1)
	if err != nil || len(page) != 1 || page[0].ID != first.ID {
		t.Fatalf("second page: %v", err)
	}
	page, err = r.List(ctx, 1, 2)
	if err != nil || page == nil || len(page) != 0 {
		t.Fatalf("empty page: %v", err)
	}
}

func TestHTTPWithPostgresIntegration(t *testing.T) {
	repo, pool, _ := testRepository(t)
	svc, err := service.NewWebhookService(repo, []string{"http://receiver:8081/events"})
	if err != nil {
		t.Fatal(err)
	}
	router := handler.NewRouter(pool.Ping, time.Second, handler.Routes{Webhooks: handler.NewWebhookHandler(svc, slog.New(slog.NewJSONHandler(io.Discard, nil)))})
	create := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/api/v1/webhooks", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "order-123")
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	created := create(`{"url":"http://receiver:8081/events","payload":{"a":1,"b":2}}`)
	if created.Code != 202 {
		t.Fatalf("create: %d %s", created.Code, created.Body)
	}
	var accepted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &accepted); err != nil || accepted.ID == "" {
		t.Fatal("invalid accepted response")
	}
	replayed := create(`{"url":"http://receiver:8081/events","payload":{"b":2.0,"a":1.0}}`)
	if replayed.Code != 200 || replayed.Header().Get("Location") != created.Header().Get("Location") {
		t.Fatalf("replay: %d %s", replayed.Code, replayed.Body)
	}
	conflict := create(`{"url":"http://receiver:8081/events","payload":{"a":2}}`)
	if conflict.Code != 409 {
		t.Fatalf("conflict: %d", conflict.Code)
	}
	get := httptest.NewRecorder()
	router.ServeHTTP(get, httptest.NewRequest("GET", created.Header().Get("Location"), nil))
	if get.Code != 200 || !strings.Contains(get.Body.String(), `"status":"pending"`) || strings.Contains(get.Body.String(), "claim_token") {
		t.Fatalf("get: %d %s", get.Code, get.Body)
	}
	list := httptest.NewRecorder()
	router.ServeHTTP(list, httptest.NewRequest("GET", "/api/v1/webhooks?limit=1", nil))
	if list.Code != 200 || !strings.Contains(list.Body.String(), accepted.ID) || strings.Contains(list.Body.String(), "payload") {
		t.Fatalf("list: %d %s", list.Code, list.Body)
	}
}

func createTask(t *testing.T, ctx context.Context, r *WebhookRepository, key string, attempts int32) *domain.Webhook {
	t.Helper()
	w, err := r.Create(ctx, domain.CreateWebhook{IdempotencyKey: key, URL: "https://example.com/hook", Payload: json.RawMessage(`{"event":"created"}`), MaxAttempts: attempts})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func claimTask(t *testing.T, ctx context.Context, r *WebhookRepository) *domain.Webhook {
	t.Helper()
	w, err := r.ClaimNext(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if w.ClaimToken == nil || w.LockedUntil == nil || w.Status != domain.StatusProcessing {
		t.Fatal("invalid claimed task")
	}
	return w
}

func expireTask(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id string) {
	t.Helper()
	if _, err := pool.Exec(ctx, "UPDATE webhooks SET locked_until=statement_timestamp()-interval '1 second' WHERE id=$1::uuid", id); err != nil {
		t.Fatal(err)
	}
}

func TestRepositoryCreateAndReadIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	w := createTask(t, ctx, r, "event-1", 3)
	got, err := r.GetByID(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != w.ID || got.Status != domain.StatusPending || got.Attempts != 0 || got.MaxAttempts != 3 || got.Payload == nil || got.ClaimToken != nil {
		t.Fatal("stored task differs")
	}
	if _, err := r.GetByID(ctx, testID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing ID: %v", err)
	}
	if _, err := r.ClaimNext(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ClaimNext(ctx, time.Minute); !errors.Is(err, domain.ErrNoTask) {
		t.Fatalf("empty queue: %v", err)
	}
}

func TestRepositoryConcurrentCreateIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	start := make(chan struct{})
	results := make(chan error, 16)
	for i := 0; i < cap(results); i++ {
		go func() {
			<-start
			_, err := r.Create(ctx, domain.CreateWebhook{IdempotencyKey: "same-key", URL: "https://example.com", Payload: []byte("{}"), MaxAttempts: 2})
			results <- err
		}()
	}
	close(start)
	var created, duplicates int
	for i := 0; i < cap(results); i++ {
		err := <-results
		if err == nil {
			created++
		} else if errors.Is(err, domain.ErrDuplicateKey) {
			duplicates++
		} else {
			t.Errorf("unexpected create error: %v", err)
		}
	}
	if created != 1 || duplicates != 15 {
		t.Fatalf("created=%d duplicates=%d", created, duplicates)
	}
}

func TestRepositoryConcurrentClaimIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	for i := 0; i < 16; i++ {
		createTask(t, ctx, r, fmt.Sprintf("event-%d", i), 3)
	}
	type result struct {
		task *domain.Webhook
		err  error
	}
	results := make(chan result, 32)
	start := make(chan struct{})
	for i := 0; i < cap(results); i++ {
		go func() { <-start; w, err := r.ClaimNext(ctx, time.Minute); results <- result{w, err} }()
	}
	close(start)
	ids, tokens := map[string]bool{}, map[string]bool{}
	var empty int
	for i := 0; i < cap(results); i++ {
		res := <-results
		if errors.Is(res.err, domain.ErrNoTask) {
			empty++
			continue
		}
		if res.err != nil {
			t.Errorf("claim: %v", res.err)
			continue
		}
		w := res.task
		if w.ClaimToken == nil || w.Attempts != 1 {
			t.Error("claim metadata missing")
			continue
		}
		if ids[w.ID] || tokens[*w.ClaimToken] {
			t.Error("duplicate ownership")
		}
		ids[w.ID], tokens[*w.ClaimToken] = true, true
	}
	if len(ids) != 16 || empty != 16 {
		t.Fatalf("claimed=%d empty=%d", len(ids), empty)
	}
}

func TestRepositorySkipsLockedRowsIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	first := createTask(t, ctx, r, "first", 3)
	second := createTask(t, ctx, r, "second", 3)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, "SELECT id FROM webhooks WHERE id=$1::uuid FOR UPDATE", first.ID); err != nil {
		t.Fatal(err)
	}
	claimCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	w := claimTask(t, claimCtx, r)
	if w.ID != second.ID {
		t.Fatal("locked task was claimed")
	}
	if _, err := r.ClaimNext(claimCtx, time.Minute); !errors.Is(err, domain.ErrNoTask) {
		t.Fatalf("locked-only queue: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if w := claimTask(t, ctx, r); w.ID != first.ID {
		t.Fatal("unlocked task not claimed")
	}
}

func TestRepositoryFencingAndRetryIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	w := createTask(t, ctx, r, "event", 3)
	first := claimTask(t, ctx, r)
	expireTask(t, ctx, pool, w.ID)
	assertLost := func(token string) {
		t.Helper()
		if err := r.MarkDelivered(ctx, w.ID, token); !errors.Is(err, domain.ErrClaimLost) {
			t.Fatalf("stale delivery: %v", err)
		}
		if err := r.MarkFailed(ctx, w.ID, token, "old worker"); !errors.Is(err, domain.ErrClaimLost) {
			t.Fatalf("stale failure: %v", err)
		}
		if _, err := r.ScheduleRetry(ctx, w.ID, token, time.Now(), "old worker"); !errors.Is(err, domain.ErrClaimLost) {
			t.Fatalf("stale retry: %v", err)
		}
	}
	assertLost(*first.ClaimToken) // Захват уже истёк, хотя recovery ещё не запускался.
	if n, err := r.RecoverExpired(ctx, 10); err != nil || n != 1 {
		t.Fatalf("recover=%d err=%v", n, err)
	}
	second := claimTask(t, ctx, r)
	if second.Attempts != 2 || *second.ClaimToken == *first.ClaimToken {
		t.Fatal("claim was not rotated")
	}
	assertLost(*first.ClaimToken) // Старый владелец не может изменить новый захват.
	future := time.Now().Add(time.Hour)
	status, err := r.ScheduleRetry(ctx, w.ID, *second.ClaimToken, future, "temporary error")
	if err != nil || status != domain.StatusPending {
		t.Fatalf("retry status=%s err=%v", status, err)
	}
	if _, err := r.ClaimNext(ctx, time.Minute); !errors.Is(err, domain.ErrNoTask) {
		t.Fatalf("future task was claimed: %v", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE webhooks SET next_retry_at=statement_timestamp()-interval '1 second' WHERE id=$1::uuid", w.ID); err != nil {
		t.Fatal(err)
	}
	third := claimTask(t, ctx, r)
	status, err = r.ScheduleRetry(ctx, w.ID, *third.ClaimToken, future, "attempt limit")
	if err != nil || status != domain.StatusFailed {
		t.Fatalf("exhaustion status=%s err=%v", status, err)
	}
	got, err := r.GetByID(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Attempts != 3 || got.ClaimToken != nil || got.LockedUntil != nil || got.LastError == nil || *got.LastError != "attempt limit" {
		t.Fatal("invalid exhausted task")
	}
}

func TestRepositoryTerminalStatesIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	createTask(t, ctx, r, "delivered", 3)
	w := claimTask(t, ctx, r)
	if _, err := r.ScheduleRetry(ctx, w.ID, *w.ClaimToken, time.Now().Add(-time.Second), "previous failure"); err != nil {
		t.Fatal(err)
	}
	w = claimTask(t, ctx, r)
	if err := r.MarkDelivered(ctx, w.ID, *w.ClaimToken); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetByID(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusDelivered || got.DeliveredAt == nil || got.LastError != nil || got.ClaimToken != nil || got.LockedUntil != nil {
		t.Fatal("invalid delivery state")
	}
	if err := r.MarkDelivered(ctx, w.ID, *w.ClaimToken); !errors.Is(err, domain.ErrClaimLost) {
		t.Fatalf("repeated delivery: %v", err)
	}
	createTask(t, ctx, r, "failed", 3)
	w = claimTask(t, ctx, r)
	if err := r.MarkFailed(ctx, w.ID, *w.ClaimToken, "permanent error"); err != nil {
		t.Fatal(err)
	}
	got, err = r.GetByID(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusFailed || got.Attempts != 1 || got.DeliveredAt != nil || got.LastError == nil || got.ClaimToken != nil || got.LockedUntil != nil {
		t.Fatal("invalid failed state")
	}
}

func TestRepositoryBoundedRecoveryIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	var exhaustedID string
	for i := 0; i < 3; i++ {
		createTask(t, ctx, r, fmt.Sprintf("expired-%d", i), 1)
		w := claimTask(t, ctx, r)
		expireTask(t, ctx, pool, w.ID)
		exhaustedID = w.ID
	}
	createTask(t, ctx, r, "active", 3)
	active := claimTask(t, ctx, r)
	for _, want := range []int64{2, 1, 0} {
		if got, err := r.RecoverExpired(ctx, 2); err != nil || got != want {
			t.Fatalf("recovered=%d want=%d err=%v", got, want, err)
		}
	}
	got, err := r.GetByID(ctx, exhaustedID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusFailed || got.ClaimToken != nil || got.LockedUntil != nil {
		t.Fatal("exhausted expired task was requeued")
	}
	got, err = r.GetByID(ctx, active.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.StatusProcessing || got.ClaimToken == nil || *got.ClaimToken != *active.ClaimToken {
		t.Fatal("active claim changed during recovery")
	}
}
