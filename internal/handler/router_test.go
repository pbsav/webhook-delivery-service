package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHealthDoesNotNeedDatabase(t *testing.T) {
	router := NewRouter(func(context.Context) error {
		t.Fatal("health must not call the database")
		return nil
	}, time.Second, Routes{})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))
	assertStatus(t, response, http.StatusOK, "ok")
}

func TestReadiness(t *testing.T) {
	for _, tc := range []struct {
		name   string
		check  ReadinessCheck
		code   int
		status string
	}{
		{"available", func(context.Context) error { return nil }, 200, "ready"},
		{"unavailable", func(context.Context) error { return errors.New("secret database details") }, 503, "not_ready"},
		{"timeout", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 503, "not_ready"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			NewRouter(tc.check, 10*time.Millisecond, Routes{}).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/ready", nil))
			assertStatus(t, response, tc.code, tc.status)
			if strings.Contains(response.Body.String(), "secret") {
				t.Fatal("readiness leaked dependency error")
			}
		})
	}
}

func TestReadinessPropagatesRequestCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	router := NewRouter(func(ctx context.Context) error {
		called = true
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatal("request cancellation not propagated")
		}
		return ctx.Err()
	}, time.Second, Routes{})
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/ready", nil).WithContext(ctx))
	if !called {
		t.Fatal("check was not called")
	}
	assertStatus(t, response, 503, "not_ready")
}

func assertStatus(t *testing.T, response *httptest.ResponseRecorder, code int, status string) {
	t.Helper()
	if response.Code != code || response.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("unexpected response: %d %v", response.Code, response.Header())
	}
	var body struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || body.Status != status {
		t.Fatalf("unexpected body: %s (%v)", response.Body, err)
	}
}
