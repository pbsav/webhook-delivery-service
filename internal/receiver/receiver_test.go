package receiver

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestStatsObserveInFlightAndCancellation(t *testing.T) {
	h, err := NewHandler(Config{Status: 204, Delay: time.Minute}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest("POST", "/events", strings.NewReader(`{}`)).WithContext(ctx)
	r.Header.Set("X-Webhook-ID", "00000000-0000-0000-0000-000000000001")
	r.Header.Set("X-Webhook-Attempt", "1")
	done := make(chan struct{})
	go func() { defer close(done); h.ServeHTTP(httptest.NewRecorder(), r) }()
	stats := func() (int64, int64) {
		response := httptest.NewRecorder()
		h.ServeHTTP(response, httptest.NewRequest("GET", "/stats", nil))
		var data struct {
			Requests int64 `json:"requests"`
			InFlight int64 `json:"in_flight"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
		return data.Requests, data.InFlight
	}
	deadline := time.Now().Add(time.Second)
	for {
		requests, active := stats()
		if requests == 1 && active == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("in-flight request was not visible")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("receiver did not honor cancellation")
	}
	if requests, active := stats(); requests != 1 || active != 0 {
		t.Fatalf("requests=%d active=%d", requests, active)
	}
}

func TestReceiverTransientFailureAndNoPayloadLogs(t *testing.T) {
	var logs bytes.Buffer
	h, err := NewHandler(Config{Status: 204, FailFirst: 2}, slog.New(slog.NewJSONHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{503, 503, 204} {
		r := httptest.NewRequest("POST", "/events", strings.NewReader(`{"secret":"private-payload"}`))
		r.Header.Set("X-Webhook-ID", "00000000-0000-0000-0000-000000000001")
		r.Header.Set("X-Webhook-Attempt", "1")
		response := httptest.NewRecorder()
		h.ServeHTTP(response, r)
		if response.Code != want {
			t.Fatalf("got=%d want=%d", response.Code, want)
		}
	}
	if strings.Contains(logs.String(), "private-payload") {
		t.Fatal("receiver leaked payload")
	}
}

func TestReceiverRejectsInvalidRequest(t *testing.T) {
	h, err := NewHandler(Config{Status: 204}, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"not JSON", strings.Repeat("x", (1<<20)+1)} {
		r := httptest.NewRequest("POST", "/events", strings.NewReader(body))
		response := httptest.NewRecorder()
		h.ServeHTTP(response, r)
		want := 400
		if len(body) > 1<<20 {
			want = 413
		}
		if response.Code != want {
			t.Fatal(response.Code)
		}
	}
}
