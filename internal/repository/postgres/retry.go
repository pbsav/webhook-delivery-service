package postgres

import (
	"context"
	"fmt"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

func (r *WebhookRepository) Retry(ctx context.Context, id, key string) (bool, error) {
	if len(key) < 1 || len(key) > 256 {
		return false, fmt.Errorf("%w: invalid retry key", domain.ErrInvalidInput)
	}
	for _, c := range key {
		if c < 33 || c > 126 {
			return false, fmt.Errorf("%w: invalid retry key", domain.ErrInvalidInput)
		}
	}
	if err := validateUUID(id); err != nil {
		return false, err
	}
	var result string
	if err := r.db.QueryRow(ctx, `SELECT retry_webhook($1::uuid,$2)`, id, key).Scan(&result); err != nil {
		return false, databaseError("retry webhook", err)
	}
	switch result {
	case "accepted":
		return false, nil
	case "replay":
		return true, nil
	case "not_found":
		return false, domain.ErrNotFound
	default:
		return false, domain.ErrRetryConflict
	}
}
