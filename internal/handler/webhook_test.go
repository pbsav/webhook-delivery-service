package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/metrics"
	"github.com/pbsav/webhook-delivery-service/internal/service"
)

const apiID = "00000000-0000-0000-0000-000000000001"

type apiStub struct {
	attempts func(context.Context, string, int32, int32) (service.AttemptPage, error)
	retry    func(context.Context, string, string) (*domain.Webhook, bool, error)
	create   func(context.Context, string, string, json.RawMessage) (*domain.Webhook, bool, error)
	get      func(context.Context, string) (*domain.Webhook, error)
	list     func(context.Context, int32, int32) (service.WebhookPage, error)
}

func (s apiStub) Attempts(ctx context.Context, id string, limit, offset int32) (service.AttemptPage, error) {
	return s.attempts(ctx, id, limit, offset)
}
func (s apiStub) Retry(ctx context.Context, id, key string) (*domain.Webhook, bool, error) {
	return s.retry(ctx, id, key)
}

func (s apiStub) Create(ctx context.Context, key, url string, body json.RawMessage) (*domain.Webhook, bool, error) {
	return s.create(ctx, key, url, body)
}
func (s apiStub) GetByID(ctx context.Context, id string) (*domain.Webhook, error) {
	return s.get(ctx, id)
}
func (s apiStub) List(ctx context.Context, limit, offset int32) (service.WebhookPage, error) {
	return s.list(ctx, limit, offset)
}

func apiRouter(s apiStub, logs io.Writer) http.Handler {
	return NewRouter(func(context.Context) error { return nil }, time.Second, Routes{
		Webhooks: NewWebhookHandler(s, slog.New(slog.NewJSONHandler(logs, nil))), Metrics: metrics.NewHTTP(),
	})
}

func createRequest(body string) *http.Request {
	r := httptest.NewRequest("POST", "/api/v1/webhooks", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", "event-1")
	return r
}

func TestCreateAcceptedAndReplay(t *testing.T) {
	for _, replayed := range []bool{false, true} {
		router := apiRouter(apiStub{create: func(ctx context.Context, key, url string, payload json.RawMessage) (*domain.Webhook, bool, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("missing operation deadline")
			}
			if key != "event-1" || url != "http://receiver:8081/events" || string(payload) != `{"x":1}` {
				t.Fatal("incorrect request mapping")
			}
			return &domain.Webhook{ID: apiID, Status: domain.StatusPending}, replayed, nil
		}}, io.Discard)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, createRequest(`{"url":"http://receiver:8081/events","payload":{"x":1}}`))
		want := 202
		if replayed {
			want = 200
		}
		if response.Code != want || response.Header().Get("Location") != "/api/v1/webhooks/"+apiID || response.Header().Get("X-Request-ID") == "" {
			t.Fatalf("response=%d %s", response.Code, response.Body)
		}
		if (response.Header().Get("Idempotency-Replayed") == "true") != replayed {
			t.Fatal("missing replay marker")
		}
	}
}

func TestMalformedCreateDoesNotCallService(t *testing.T) {
	router := apiRouter(apiStub{}, io.Discard)
	for _, body := range []string{"", "{", "[]", `{"url":"x","payload":{},"status":"delivered"}`, `{} {}`, `{} garbage`} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, createRequest(body))
		if response.Code != 400 {
			t.Fatalf("body=%s status=%d", body, response.Code)
		}
	}
	r := createRequest(`{}`)
	r.Header.Set("Content-Type", "text/plain")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, r)
	if response.Code != 415 {
		t.Fatal(response.Code)
	}
	r = createRequest(`{}`)
	r.Header.Del("Idempotency-Key")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, r)
	if response.Code != 400 {
		t.Fatal(response.Code)
	}
	r = createRequest(`{}`)
	r.Header.Add("Idempotency-Key", "second")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, r)
	if response.Code != 400 {
		t.Fatal(response.Code)
	}
	// Проверяем лимит тела без известного Content-Length.
	r = createRequest(`{"url":"x","payload":"` + strings.Repeat("x", MaxRequestBodyBytes) + `"}`)
	r.ContentLength = -1
	response = httptest.NewRecorder()
	router.ServeHTTP(response, r)
	if response.Code != 413 {
		t.Fatalf("large body: %d", response.Code)
	}
}

func TestErrorMappingAndNoSensitiveData(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code int
	}{
		{domain.ErrInvalidInput, 400}, {domain.ErrNotFound, 404}, {domain.ErrIdempotencyConflict, 409},
		{context.DeadlineExceeded, 504}, {context.Canceled, 408}, {errors.New("password=secret; payload=private"), 500},
	} {
		var logs bytes.Buffer
		router := apiRouter(apiStub{get: func(context.Context, string) (*domain.Webhook, error) { return nil, tc.err }}, &logs)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("GET", "/api/v1/webhooks/"+apiID, nil))
		if response.Code != tc.code || !json.Valid(response.Body.Bytes()) {
			t.Fatalf("status=%d body=%s", response.Code, response.Body)
		}
		if strings.Contains(response.Body.String()+logs.String(), "secret") || strings.Contains(response.Body.String()+logs.String(), "private") {
			t.Fatal("sensitive data leaked")
		}
	}
}

func TestDetailAndListHideClaimFields(t *testing.T) {
	token := "internal-token"
	task := &domain.Webhook{ID: apiID, Status: domain.StatusProcessing, ClaimToken: &token, Payload: []byte(`{"x":1}`)}
	router := apiRouter(apiStub{
		get: func(_ context.Context, id string) (*domain.Webhook, error) {
			if id != apiID {
				t.Fatal(id)
			}
			return task, nil
		},
		list: func(_ context.Context, limit, offset int32) (service.WebhookPage, error) {
			if limit != 2 || offset != 1 {
				t.Fatal("pagination not forwarded")
			}
			return service.WebhookPage{Items: []domain.WebhookSummary{{ID: task.ID, Status: task.Status}}, Limit: 2, Offset: 1, HasMore: true}, nil
		},
	}, io.Discard)
	for _, path := range []string{"/api/v1/webhooks/" + apiID, "/api/v1/webhooks?limit=2&offset=1"} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("GET", path, nil))
		if response.Code != 200 || strings.Contains(response.Body.String(), token) || strings.Contains(response.Body.String(), "claim_token") || strings.Contains(response.Body.String(), "locked_until") {
			t.Fatalf("unsafe detail: %s", response.Body)
		}
		if strings.Contains(path, "?") && strings.Contains(response.Body.String(), "payload") {
			t.Fatal("list includes large payloads")
		}
	}
}

func TestPaginationAndRoutingErrors(t *testing.T) {
	router := apiRouter(apiStub{}, io.Discard)
	for _, suffix := range []string{"?limit=0", "?limit=101", "?offset=-1", "?limit=x", "?limit=1&limit=2", "?offset=2147483648", "?unknown=1", "?limit=1;offset=2"} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest("GET", "/api/v1/webhooks"+suffix, nil))
		if response.Code != 400 {
			t.Fatalf("query=%s status=%d", suffix, response.Code)
		}
	}
	for _, tc := range []struct {
		method, path string
		code         int
	}{{"GET", "/unknown", 404}, {"DELETE", "/api/v1/webhooks", 405}, {"POST", "/metrics", 405}} {
		response := httptest.NewRecorder()
		router.ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
		if response.Code != tc.code || !json.Valid(response.Body.Bytes()) {
			t.Fatal(response.Code)
		}
	}
}

func TestMetricsUseRoutePattern(t *testing.T) {
	router := apiRouter(apiStub{get: func(context.Context, string) (*domain.Webhook, error) { return nil, domain.ErrNotFound }}, io.Discard)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest("GET", "/api/v1/webhooks/"+apiID, nil))
	response = httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	body := response.Body.String()
	if response.Code != 200 || !strings.Contains(body, `route="/api/v1/webhooks/{id}"`) || !strings.Contains(body, `status="404"`) || strings.Contains(body, apiID) || !strings.Contains(body, "go_goroutines") {
		t.Fatal("incorrect metric labels or missing Go metrics")
	}
}
