package service

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	endpointpolicy "github.com/pbsav/webhook-delivery-service/internal/endpoint"
)

const DefaultMaxAttempts int32 = 5
const MaxPayloadBytes = 1 << 20

type WebhookRepository interface {
	ListAttempts(context.Context, string, int32, int32) ([]domain.Attempt, error)
	Retry(context.Context, string, string) (bool, error)
	Create(context.Context, domain.CreateWebhook) (*domain.Webhook, error)
	FindReplay(context.Context, domain.CreateWebhook) (*domain.Webhook, error)
	GetByID(context.Context, string) (*domain.Webhook, error)
	List(context.Context, int32, int32) ([]domain.WebhookSummary, error)
}

type WebhookService struct {
	repository WebhookRepository
	allowed    map[string]struct{}
}

func NewWebhookService(repository WebhookRepository, allowedURLs []string) (*WebhookService, error) {
	if len(allowedURLs) == 0 {
		return nil, fmt.Errorf("at least one allowed webhook URL is required")
	}
	allowed := make(map[string]struct{}, len(allowedURLs))
	for _, raw := range allowedURLs {
		if !validEndpoint(raw) {
			return nil, fmt.Errorf("allowed webhook endpoints must be absolute HTTP(S) URLs without credentials or fragments")
		}
		allowed[raw] = struct{}{}
	}
	return &WebhookService{repository: repository, allowed: allowed}, nil
}

func (s *WebhookService) Create(ctx context.Context, key, endpoint string, payload json.RawMessage) (*domain.Webhook, bool, error) {
	if len(key) == 0 || len(key) > 256 {
		return nil, false, invalid("Idempotency-Key must contain 1 to 256 visible ASCII characters")
	}
	for _, c := range key {
		if c < 33 || c > 126 {
			return nil, false, invalid("Idempotency-Key must contain 1 to 256 visible ASCII characters")
		}
	}
	if !validEndpoint(endpoint) {
		return nil, false, invalid("url must be an absolute HTTP(S) URL without credentials or fragments")
	}
	if _, ok := s.allowed[endpoint]; !ok {
		return nil, false, invalid("url is not an allowed webhook endpoint")
	}
	if len(payload) > MaxPayloadBytes || !utf8.Valid(payload) || !json.Valid(payload) {
		return nil, false, invalid("payload must be valid JSON within the size limit")
	}
	input := domain.CreateWebhook{IdempotencyKey: key, URL: endpoint, Payload: payload, MaxAttempts: DefaultMaxAttempts}
	w, err := s.repository.Create(ctx, input)
	if !errors.Is(err, domain.ErrDuplicateKey) {
		return w, false, err
	}
	w, err = s.repository.FindReplay(ctx, input)
	return w, err == nil, err
}

func (s *WebhookService) GetByID(ctx context.Context, id string) (*domain.Webhook, error) {

	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return nil, invalid("id must be a UUID")
	}
	decoded, err := hex.DecodeString(strings.ReplaceAll(id, "-", ""))
	if err != nil || len(decoded) != 16 {
		return nil, invalid("id must be a UUID")
	}
	return s.repository.GetByID(ctx, id)
}

type WebhookPage struct {
	Items   []domain.WebhookSummary
	Limit   int32
	Offset  int32
	HasMore bool
}

func (s *WebhookService) List(ctx context.Context, limit, offset int32) (WebhookPage, error) {
	if limit < 1 || limit > 100 || offset < 0 {
		return WebhookPage{}, invalid("limit must be 1..100 and offset must be nonnegative")
	}
	items, err := s.repository.List(ctx, limit+1, offset)
	if err != nil {
		return WebhookPage{}, err
	}
	more := len(items) > int(limit)
	if more {
		items = items[:limit]
	}
	return WebhookPage{Items: items, Limit: limit, Offset: offset, HasMore: more}, nil
}

func validEndpoint(raw string) bool {
	return endpointpolicy.ValidURL(raw)
}

func invalid(message string) error { return fmt.Errorf("%w: %s", domain.ErrInvalidInput, message) }
