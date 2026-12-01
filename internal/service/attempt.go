package service

import (
	"context"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

type AttemptPage struct {
	Items   []domain.Attempt `json:"items"`
	Limit   int32            `json:"limit"`
	Offset  int32            `json:"offset"`
	HasMore bool             `json:"has_more"`
}

func (s *WebhookService) Attempts(ctx context.Context, id string, limit, offset int32) (AttemptPage, error) {
	if limit < 1 || limit > 100 || offset < 0 {
		return AttemptPage{}, invalid("invalid pagination")
	}
	if _, err := s.GetByID(ctx, id); err != nil {
		return AttemptPage{}, err
	}
	items, err := s.repository.ListAttempts(ctx, id, limit+1, offset)
	if err != nil {
		return AttemptPage{}, err
	}
	more := len(items) > int(limit)
	if more {
		items = items[:limit]
	}
	return AttemptPage{Items: items, Limit: limit, Offset: offset, HasMore: more}, nil
}

func (s *WebhookService) Retry(ctx context.Context, id, key string) (*domain.Webhook, bool, error) {
	if len(key) < 1 || len(key) > 256 {
		return nil, false, invalid("Idempotency-Key is required")
	}
	for _, c := range key {
		if c < 33 || c > 126 {
			return nil, false, invalid("Idempotency-Key must use visible ASCII")
		}
	}
	task, err := s.GetByID(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if _, ok := s.allowed[task.URL]; !ok {
		return nil, false, invalid("url is not an allowed webhook endpoint")
	}
	replay, err := s.repository.Retry(ctx, id, key)
	if err != nil {
		return nil, false, err
	}
	// Читаем состояние после записи: воркер уже мог успеть забрать задание.
	task, err = s.repository.GetByID(ctx, id)
	return task, replay, err
}
