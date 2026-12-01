package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/handler"
	"github.com/pbsav/webhook-delivery-service/internal/service"
)

func TestAttemptHistoryRecoveryIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	event := createTask(t, ctx, r, "history", 3)
	first := claimTask(t, ctx, r)
	code := 503
	status, err := r.CompleteAttempt(ctx, event.ID, *first.ClaimToken, domain.AttemptResult{Retryable: true, HTTPStatus: &code, Duration: 12 * time.Millisecond, Reason: "receiver HTTP status 503", NextRetryAt: time.Now()})
	if err != nil || status != domain.StatusPending {
		t.Fatalf("retry: status=%s err=%v", status, err)
	}
	second := claimTask(t, ctx, r)
	expireTask(t, ctx, pool, event.ID)
	if n, err := r.RecoverExpired(ctx, 10); err != nil || n != 1 {
		t.Fatalf("recover: n=%d err=%v", n, err)
	}
	if _, err := r.CompleteAttempt(ctx, event.ID, *second.ClaimToken, domain.AttemptResult{Delivered: true}); !errors.Is(err, domain.ErrClaimLost) {
		t.Fatalf("expired owner: %v", err)
	}
	third := claimTask(t, ctx, r)
	code = 204
	status, err = r.CompleteAttempt(ctx, event.ID, *third.ClaimToken, domain.AttemptResult{Delivered: true, HTTPStatus: &code, Duration: 8 * time.Millisecond})
	if err != nil || status != domain.StatusDelivered {
		t.Fatalf("delivered: status=%s err=%v", status, err)
	}
	attempts, err := r.ListAttempts(ctx, event.ID, 20, 0)
	if err != nil || len(attempts) != 3 {
		t.Fatalf("attempts=%+v err=%v", attempts, err)
	}
	for i, outcome := range []string{"retry", "expired", "delivered"} {
		if attempts[i].Outcome != outcome || attempts[i].Number != int32(i+1) || attempts[i].FinishedAt == nil {
			t.Fatalf("attempt=%+v", attempts[i])
		}
	}
	if *attempts[0].HTTPStatus != 503 || *attempts[0].DurationMS != 12 || attempts[1].HTTPStatus != nil || attempts[1].DurationMS != nil || *attempts[2].HTTPStatus != 204 {
		t.Fatalf("wrong HTTP metadata: %+v", attempts)
	}
}

func TestHistoryAndManualRetryRollbackIntegration(t *testing.T) {
	r, pool, ctx := testRepository(t)
	event := createTask(t, ctx, r, "atomic", 1)
	claim := claimTask(t, ctx, r)
	if _, err := pool.Exec(ctx, "ALTER TABLE delivery_attempts ADD CONSTRAINT reject_finish CHECK (outcome='processing') NOT VALID"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Reason: "permanent failure"}); err == nil {
		t.Fatal("history failure was ignored")
	}
	w, err := r.GetByID(ctx, event.ID)
	if err != nil || w.Status != domain.StatusProcessing {
		t.Fatalf("partial state update: %+v %v", w, err)
	}
	attempts, err := r.ListAttempts(ctx, event.ID, 20, 0)
	if err != nil || len(attempts) != 1 || attempts[0].Outcome != "processing" {
		t.Fatal("history changed despite rollback")
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE delivery_attempts DROP CONSTRAINT reject_finish"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Reason: "permanent failure"}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE webhook_retries ADD CONSTRAINT reject_retry CHECK (false) NOT VALID"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Retry(ctx, event.ID, "atomic-key"); err == nil {
		t.Fatal("retry audit failure was ignored")
	}
	w, err = r.GetByID(ctx, event.ID)
	if err != nil || w.Status != domain.StatusFailed || w.MaxAttempts != 1 {
		t.Fatalf("retry partially committed: %+v %v", w, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE webhook_retries DROP CONSTRAINT reject_retry"); err != nil {
		t.Fatal(err)
	}
	if replay, err := r.Retry(ctx, event.ID, "atomic-key"); err != nil || replay {
		t.Fatalf("failed transaction left retry key: %v %v", replay, err)
	}
}

func TestManualRetryConcurrencyIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	event := createTask(t, ctx, r, "manual-retry", 1)
	fail := func() {
		claim := claimTask(t, ctx, r)
		if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Reason: "permanent failure"}); err != nil {
			t.Fatal(err)
		}
	}
	fail()
	var accepted, replays atomic.Int32
	var group sync.WaitGroup
	for i := 0; i < 16; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			replay, err := r.Retry(ctx, event.ID, "same-retry")
			if err != nil {
				t.Error(err)
				return
			}
			if replay {
				replays.Add(1)
			} else {
				accepted.Add(1)
			}
		}()
	}
	group.Wait()
	if accepted.Load() != 1 || replays.Load() != 15 {
		t.Fatalf("accepted=%d replays=%d", accepted.Load(), replays.Load())
	}
	w, err := r.GetByID(ctx, event.ID)
	if err != nil || w.Attempts != 1 || w.MaxAttempts != 6 || w.Status != domain.StatusPending {
		t.Fatalf("after retry: %+v %v", w, err)
	}
	if _, err := r.Retry(ctx, event.ID, "another-key"); !errors.Is(err, domain.ErrRetryConflict) {
		t.Fatalf("pending retry: %v", err)
	}
	fail()
	if replay, err := r.Retry(ctx, event.ID, "same-retry"); err != nil || !replay {
		t.Fatalf("replay: %v %v", replay, err)
	}
	w, _ = r.GetByID(ctx, event.ID)
	if w.Status != domain.StatusFailed || w.Attempts != 2 {
		t.Fatal("replay queued a second run")
	}
	if replay, err := r.Retry(ctx, event.ID, "next-retry"); err != nil || replay {
		t.Fatalf("next retry: %v %v", replay, err)
	}
	claim := claimTask(t, ctx, r)
	if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Delivered: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Retry(ctx, event.ID, "delivered-key"); !errors.Is(err, domain.ErrRetryConflict) {
		t.Fatalf("delivered retry: %v", err)
	}
	attempts, err := r.ListAttempts(ctx, event.ID, 20, 0)
	if err != nil || len(attempts) != 3 || attempts[2].Number != 3 {
		t.Fatalf("history lost: %+v %v", attempts, err)
	}
}

func TestAttemptAndRetryAPIIntegration(t *testing.T) {
	r, _, ctx := testRepository(t)
	event := createTask(t, ctx, r, "api-manual", 1)
	svc, err := service.NewWebhookService(r, []string{event.URL})
	if err != nil {
		t.Fatal(err)
	}
	router := handler.NewRouter(func(context.Context) error { return nil }, time.Second, handler.Routes{Webhooks: handler.NewWebhookHandler(svc, slog.New(slog.NewTextHandler(io.Discard, nil)))})
	call := func(method, path, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/api/v1/webhooks/"+event.ID+path, strings.NewReader(body))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	if response := call("POST", "/retry", "key", ""); response.Code != 409 {
		t.Fatalf("pending: %d %s", response.Code, response.Body)
	}
	claim := claimTask(t, ctx, r)
	if response := call("GET", "/attempts", "", ""); response.Code != 200 || !strings.Contains(response.Body.String(), "processing") || strings.Contains(response.Body.String(), *claim.ClaimToken) {
		t.Fatalf("processing history: %d %s", response.Code, response.Body)
	}
	if _, err := r.CompleteAttempt(ctx, event.ID, *claim.ClaimToken, domain.AttemptResult{Reason: "permanent failure"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, key, body string
		status          int
	}{{"/retry", "", "", 400}, {"/retry", "key", "{}", 400}, {"/retry?x=1", "key", "", 400}, {"/retry", "key", "", 202}, {"/retry", "key", "", 200}} {
		response := call("POST", tc.path, tc.key, tc.body)
		if response.Code != tc.status {
			t.Fatalf("retry got=%d want=%d %s", response.Code, tc.status, response.Body)
		}
		if tc.status == 200 && response.Header().Get("Idempotency-Replayed") != "true" {
			t.Fatal("missing replay marker")
		}
	}
	response := call("GET", "/attempts?limit=1", "", "")
	var page service.AttemptPage
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &page) != nil || len(page.Items) != 1 || page.Items[0].Outcome != "failed" {
		t.Fatalf("history response: %s", response.Body)
	}
	if response := call("GET", "/attempts?limit=0", "", ""); response.Code != 400 {
		t.Fatalf("bad pagination: %d", response.Code)
	}
}
