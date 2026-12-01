package service

import (
	"context"
	"errors"
	"testing"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

func TestRetryRejectsRemovedEndpoint(t *testing.T) {
	svc := newTestService(t, repositoryStub{get: func(context.Context, string) (*domain.Webhook, error) {
		return &domain.Webhook{ID: taskID, URL: "http://removed.example/events", Status: domain.StatusFailed}, nil
	}})
	if _, _, err := svc.Retry(context.Background(), taskID, "retry-key"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("removed URL accepted: %v", err)
	}
}

func TestRetryValidationBeforeDatabase(t *testing.T) {
	svc := newTestService(t, repositoryStub{})
	for _, key := range []string{"", "has spaces", "\n"} {
		if _, _, err := svc.Retry(context.Background(), taskID, key); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatal(err)
		}
	}
	if _, _, err := svc.Retry(context.Background(), "invalid-id", "key"); !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatal(err)
	}
}
