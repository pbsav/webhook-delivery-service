package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

const endpoint = "http://receiver:8081/events"
const taskID = "00000000-0000-0000-0000-000000000001"

type repositoryStub struct {
	attempts func(context.Context, string, int32, int32) ([]domain.Attempt, error)
	retry    func(context.Context, string, string) (bool, error)
	create   func(context.Context, domain.CreateWebhook) (*domain.Webhook, error)
	replay   func(context.Context, domain.CreateWebhook) (*domain.Webhook, error)
	get      func(context.Context, string) (*domain.Webhook, error)
	list     func(context.Context, int32, int32) ([]domain.WebhookSummary, error)
}

func (r repositoryStub) ListAttempts(ctx context.Context, id string, limit, offset int32) ([]domain.Attempt, error) {
	return r.attempts(ctx, id, limit, offset)
}
func (r repositoryStub) Retry(ctx context.Context, id, key string) (bool, error) {
	return r.retry(ctx, id, key)
}

func (r repositoryStub) Create(ctx context.Context, in domain.CreateWebhook) (*domain.Webhook, error) {
	return r.create(ctx, in)
}
func (r repositoryStub) FindReplay(ctx context.Context, in domain.CreateWebhook) (*domain.Webhook, error) {
	return r.replay(ctx, in)
}
func (r repositoryStub) GetByID(ctx context.Context, id string) (*domain.Webhook, error) {
	return r.get(ctx, id)
}
func (r repositoryStub) List(ctx context.Context, limit, offset int32) ([]domain.WebhookSummary, error) {
	return r.list(ctx, limit, offset)
}

func newTestService(t *testing.T, repository repositoryStub) *WebhookService {
	t.Helper()
	s, err := NewWebhookService(repository, []string{endpoint})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCreateValidationBeforeDatabase(t *testing.T) {
	s := newTestService(t, repositoryStub{})
	for _, tc := range []struct{ name, key, url, payload string }{
		{"missing key", "", endpoint, "{}"},
		{"space in key", "bad key", endpoint, "{}"},
		{"unallowed", "key", "http://localhost:5432/", "{}"},
		{"different query", "key", endpoint + "?redirect=localhost", "{}"},
		{"different path", "key", endpoint + "/other", "{}"},
		{"credentials", "key", "http://user:secret@receiver:8081/events", "{}"},
		{"fragment", "key", endpoint + "#fragment", "{}"},
		{"relative URL", "key", "/events", "{}"},
		{"invalid JSON", "key", endpoint, "{"},
		{"invalid UTF-8", "key", endpoint, string([]byte{'"', 0xff, '"'})},
		{"missing payload", "key", endpoint, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := s.Create(context.Background(), tc.key, tc.url, json.RawMessage(tc.payload)); !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("got %v", err)
			}
		})
	}
	for _, invalidID := range []string{"", "wrong", "00000000-0000-0000-0000-0000000000--"} {
		if _, err := s.GetByID(context.Background(), invalidID); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatalf("invalid UUID accepted: %s", invalidID)
		}
	}
}

func TestCreateAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		createErr, replayErr error
	}{
		{"new", nil, nil},
		{"replay", domain.ErrDuplicateKey, nil},
		{"conflict", domain.ErrDuplicateKey, domain.ErrIdempotencyConflict},
		{"database error", context.DeadlineExceeded, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			stored := &domain.Webhook{ID: taskID}
			replayCalls := 0
			s := newTestService(t, repositoryStub{
				create: func(got context.Context, in domain.CreateWebhook) (*domain.Webhook, error) {
					if got != ctx || in.MaxAttempts != 5 || in.IdempotencyKey != "key" || in.URL != endpoint || string(in.Payload) != "null" {
						t.Fatal("incorrect create input")
					}
					return stored, tc.createErr
				},
				replay: func(context.Context, domain.CreateWebhook) (*domain.Webhook, error) {
					replayCalls++
					return stored, tc.replayErr
				},
			})
			got, replayed, err := s.Create(ctx, "key", endpoint, json.RawMessage("null"))
			wantErr := tc.createErr
			if tc.createErr == domain.ErrDuplicateKey {
				wantErr = tc.replayErr
			}
			if !errors.Is(err, wantErr) || (err == nil && got != stored) || replayed != (tc.name == "replay") {
				t.Fatalf("replayed=%v err=%v", replayed, err)
			}
			if (replayCalls == 1) != (tc.createErr == domain.ErrDuplicateKey) {
				t.Fatal("unexpected replay lookup")
			}
		})
	}
}

func TestListPagination(t *testing.T) {
	s := newTestService(t, repositoryStub{list: func(_ context.Context, limit, offset int32) ([]domain.WebhookSummary, error) {
		if limit != 3 || offset != 4 {
			t.Fatal("expected extra row for has_more")
		}
		return []domain.WebhookSummary{{ID: "1"}, {ID: "2"}, {ID: "3"}}, nil
	}})
	page, err := s.List(context.Background(), 2, 4)
	if err != nil || len(page.Items) != 2 || !page.HasMore || page.Limit != 2 || page.Offset != 4 {
		t.Fatalf("page=%+v err=%v", page, err)
	}
	for _, args := range [][2]int32{{0, 0}, {101, 0}, {1, -1}} {
		if _, err := s.List(context.Background(), args[0], args[1]); !errors.Is(err, domain.ErrInvalidInput) {
			t.Fatal(err)
		}
	}
}

func TestAllowedEndpointsConfiguration(t *testing.T) {
	for _, endpoints := range [][]string{nil, {""}, {"file:///etc/passwd"}, {"https://user:secret@example.com/hook"}, {"https://example.com/#"}} {
		if _, err := NewWebhookService(repositoryStub{}, endpoints); err == nil {
			t.Fatal("invalid allowlist accepted")
		}
	}
}
