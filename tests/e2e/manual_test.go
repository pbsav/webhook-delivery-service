package e2e

import (
	"context"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

func TestComposeSignedManualRetry(t *testing.T) {
	if !*composeEnabled && os.Getenv("RUN_COMPOSE_E2E") != "1" {
		t.Skip("enable Compose E2E to run signed manual retry")
	}
	s := newStack(t)
	s.reset(t, map[string]string{"RECEIVER_STATUS": "400"})
	id := s.create(t)
	s.waitEvent(t, id, 8*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusFailed })
	s.values["RECEIVER_STATUS"] = "204"
	s.compose(t, "up", "--no-deps", "-d", "--force-recreate", "receiver")
	s.refreshAddresses(t)
	s.waitHTTP(t, s.receiver+"/health")
	for _, expected := range []int{202, 200} {
		request, err := http.NewRequest("POST", s.api+"/api/v1/webhooks/"+id+"/retry", nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Idempotency-Key", "manual-e2e-retry")
		response, err := s.client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != expected {
			t.Fatalf("retry: status=%d body=%s", response.StatusCode, body)
		}
	}
	event := s.waitEvent(t, id, 8*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusDelivered })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	attempts, err := s.repo.ListAttempts(ctx, id, 100, 0)
	if err != nil || len(attempts) != int(event.Attempts) || len(attempts) < 2 {
		t.Fatalf("history: %+v %v", attempts, err)
	}
	last := attempts[len(attempts)-1]
	if attempts[0].Outcome != "failed" || attempts[0].HTTPStatus == nil || *attempts[0].HTTPStatus != 400 || last.Outcome != "delivered" || last.HTTPStatus == nil || *last.HTTPStatus != 204 || last.DurationMS == nil {
		t.Fatalf("incomplete history: %+v", attempts)
	}
}
