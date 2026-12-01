package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

func (r *WebhookRepository) CompleteAttempt(ctx context.Context, id, token string, result domain.AttemptResult) (domain.Status, error) {
	if err := validateClaim(id, token); err != nil {
		return "", err
	}
	if result.Duration < 0 || result.Retryable && result.NextRetryAt.IsZero() || result.HTTPStatus != nil && (*result.HTTPStatus < 100 || *result.HTTPStatus > 599) {
		return "", fmt.Errorf("%w: invalid attempt result", domain.ErrInvalidInput)
	}
	var status domain.Status
	err := r.db.QueryRow(ctx, `UPDATE webhooks SET
 status=CASE WHEN $3 THEN 'delivered' WHEN $4 AND attempts<max_attempts THEN 'pending' ELSE 'failed' END,
 delivered_at=CASE WHEN $3 THEN statement_timestamp() ELSE NULL END,
 next_retry_at=CASE WHEN NOT $3 AND $4 AND attempts<max_attempts THEN $5::timestamptz ELSE next_retry_at END,
 last_error=CASE WHEN $3 THEN NULL ELSE $6 END,last_http_status=$7,last_duration_ms=$8,
 locked_until=NULL,claim_token=NULL,updated_at=statement_timestamp()
 WHERE id=$1::uuid AND claim_token=$2::uuid AND status='processing' AND locked_until>statement_timestamp()
 RETURNING status`, id, token, result.Delivered, result.Retryable, result.NextRetryAt, result.Reason, result.HTTPStatus, result.Duration.Milliseconds()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.ErrClaimLost
	}
	if err != nil {
		return "", databaseError("complete delivery attempt", err)
	}
	return status, nil
}

func (r *WebhookRepository) ListAttempts(ctx context.Context, id string, limit, offset int32) ([]domain.Attempt, error) {
	if err := validateUUID(id); err != nil {
		return nil, err
	}
	if limit < 1 || limit > 101 || offset < 0 {
		return nil, fmt.Errorf("%w: invalid pagination", domain.ErrInvalidInput)
	}
	rows, err := r.db.Query(ctx, `SELECT attempt_number,started_at,finished_at,outcome,http_status,duration_ms,error
 FROM delivery_attempts WHERE webhook_id=$1::uuid ORDER BY attempt_number,started_at,claim_token LIMIT $2 OFFSET $3`, id, limit, offset)
	if err != nil {
		return nil, databaseError("list delivery attempts", err)
	}
	defer rows.Close()
	items := make([]domain.Attempt, 0)
	for rows.Next() {
		var a domain.Attempt
		if err := rows.Scan(&a.Number, &a.StartedAt, &a.FinishedAt, &a.Outcome, &a.HTTPStatus, &a.DurationMS, &a.Error); err != nil {
			return nil, databaseError("scan delivery attempt", err)
		}
		items = append(items, a)
	}
	if err := rows.Err(); err != nil {
		return nil, databaseError("list delivery attempts", err)
	}
	return items, nil
}
