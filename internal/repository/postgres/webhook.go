package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

type DBTX interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

type WebhookRepository struct {
	db DBTX
}

func NewWebhookRepository(db DBTX) *WebhookRepository {
	return &WebhookRepository{db: db}
}

func (r *WebhookRepository) QueueSnapshot(ctx context.Context) (domain.QueueSnapshot, error) {
	var snapshot domain.QueueSnapshot
	err := r.db.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE status='pending'),
		count(*) FILTER (WHERE status='processing'),
		count(*) FILTER (WHERE status='delivered'),
		count(*) FILTER (WHERE status='failed'),
		count(*) FILTER (WHERE status='pending' AND next_retry_at<=statement_timestamp()),
		count(*) FILTER (WHERE status='processing' AND locked_until<=statement_timestamp()),
		coalesce(extract(epoch FROM statement_timestamp()-min(next_retry_at)
			FILTER (WHERE status='pending' AND next_retry_at<=statement_timestamp())),0)::double precision
		FROM webhooks`).Scan(&snapshot.Pending, &snapshot.Processing, &snapshot.Delivered, &snapshot.Failed,
		&snapshot.Due, &snapshot.ExpiredClaims, &snapshot.OldestDueAgeSeconds)
	if err != nil {
		return domain.QueueSnapshot{}, databaseError("sample webhook queue", err)
	}
	return snapshot, nil
}

const columns = `w.id::text, w.idempotency_key, w.url, w.payload, w.status,
	w.attempts, w.max_attempts, w.next_retry_at, w.locked_until, w.claim_token::text,
	w.last_error, w.created_at, w.updated_at, w.delivered_at`

func (r *WebhookRepository) Create(ctx context.Context, input domain.CreateWebhook) (*domain.Webhook, error) {
	if strings.TrimSpace(input.IdempotencyKey) == "" || strings.TrimSpace(input.URL) == "" ||
		!utf8.Valid(input.Payload) || !json.Valid(input.Payload) || input.MaxAttempts < 1 {
		return nil, fmt.Errorf("%w: key, URL, valid JSON and positive max_attempts are required", domain.ErrInvalidInput)
	}
	w, err := scanWebhook(r.db.QueryRow(ctx, `INSERT INTO webhooks AS w
		(idempotency_key, url, payload, max_attempts) VALUES ($1, $2, $3::jsonb, $4)
		RETURNING `+columns, input.IdempotencyKey, input.URL, []byte(input.Payload), input.MaxAttempts))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "webhooks_idempotency_key_unique" {
			return nil, domain.ErrDuplicateKey
		}
		if errors.As(err, &pgErr) && (pgErr.Code == "22P02" || pgErr.Code == "22003" || pgErr.Code == "22021" || pgErr.Code == "22P05") {
			return nil, fmt.Errorf("%w: payload is not supported by PostgreSQL JSONB", domain.ErrInvalidInput)
		}
		return nil, databaseError("create webhook", err)
	}
	return w, nil
}

// Сравниваем JSON в БД: порядок ключей не важен, точность чисел сохраняется.
func (r *WebhookRepository) FindReplay(ctx context.Context, input domain.CreateWebhook) (*domain.Webhook, error) {
	var matches bool
	w, err := scanWebhook(r.db.QueryRow(ctx, `SELECT `+columns+`, (w.url=$2 AND w.payload=$3::jsonb)
		FROM webhooks w WHERE w.idempotency_key=$1`, input.IdempotencyKey, input.URL, []byte(input.Payload)), &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, databaseError("find webhook replay", err)
	}
	if !matches {
		return nil, domain.ErrIdempotencyConflict
	}
	return w, nil
}

func (r *WebhookRepository) List(ctx context.Context, limit, offset int32) ([]domain.WebhookSummary, error) {
	// Лишняя строка нужна для has_more.
	if limit < 1 || limit > 101 || offset < 0 {
		return nil, fmt.Errorf("%w: invalid pagination", domain.ErrInvalidInput)
	}
	rows, err := r.db.Query(ctx, `SELECT w.id::text, w.url, w.status, w.attempts, w.max_attempts,
		w.created_at, w.updated_at, w.delivered_at FROM webhooks w
		ORDER BY w.created_at DESC, w.id DESC LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, databaseError("list webhooks", err)
	}
	defer rows.Close()
	items := make([]domain.WebhookSummary, 0, limit)
	for rows.Next() {
		var w domain.WebhookSummary
		err := rows.Scan(&w.ID, &w.URL, &w.Status, &w.Attempts, &w.MaxAttempts, &w.CreatedAt, &w.UpdatedAt, &w.DeliveredAt)
		if err != nil {
			return nil, databaseError("scan webhook list", err)
		}
		items = append(items, w)
	}
	if err := rows.Err(); err != nil {
		return nil, databaseError("list webhooks", err)
	}
	return items, nil
}

func (r *WebhookRepository) GetByID(ctx context.Context, id string) (*domain.Webhook, error) {
	if err := validateUUID(id); err != nil {
		return nil, err
	}
	w, err := scanWebhook(r.db.QueryRow(ctx, `SELECT `+columns+` FROM webhooks w WHERE w.id=$1::uuid`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, databaseError("get webhook", err)
	}
	return w, nil
}

// Захват и увеличение attempts выполняются одним запросом.
func (r *WebhookRepository) ClaimNext(ctx context.Context, lease time.Duration) (*domain.Webhook, error) {
	if lease.Microseconds() < 1 {
		return nil, fmt.Errorf("%w: lease must be at least one microsecond", domain.ErrInvalidInput)
	}
	w, err := scanWebhook(r.db.QueryRow(ctx, `WITH candidate AS (
		SELECT id FROM webhooks
		WHERE status='pending' AND next_retry_at <= statement_timestamp() AND attempts < max_attempts
		ORDER BY next_retry_at, created_at, id
		FOR UPDATE SKIP LOCKED LIMIT 1
	)
	UPDATE webhooks AS w
	SET status='processing', attempts=w.attempts+1,
		locked_until=statement_timestamp()+$1::bigint*interval '1 microsecond',
		claim_token=gen_random_uuid(), updated_at=statement_timestamp()
	FROM candidate c WHERE w.id=c.id
	RETURNING `+columns, lease.Microseconds()))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNoTask
	}
	if err != nil {
		return nil, databaseError("claim webhook", err)
	}
	return w, nil
}

func (r *WebhookRepository) MarkDelivered(ctx context.Context, id, claimToken string) error {
	if err := validateClaim(id, claimToken); err != nil {
		return err
	}
	tag, err := r.db.Exec(ctx, `UPDATE webhooks SET status='delivered',
		delivered_at=statement_timestamp(), updated_at=statement_timestamp(),
		locked_until=NULL, claim_token=NULL, last_error=NULL
		WHERE id=$1::uuid AND claim_token=$2::uuid AND status='processing'
		AND locked_until > statement_timestamp()`, id, claimToken)
	return claimResult("mark webhook delivered", tag, err)
}

// При исчерпании попыток сразу ставим failed, не возвращаем задание в pending.
func (r *WebhookRepository) ScheduleRetry(ctx context.Context, id, claimToken string, next time.Time, lastError string) (domain.Status, error) {
	if err := validateClaim(id, claimToken); err != nil {
		return "", err
	}
	if next.IsZero() {
		return "", fmt.Errorf("%w: retry time is required", domain.ErrInvalidInput)
	}
	var status domain.Status
	err := r.db.QueryRow(ctx, `UPDATE webhooks SET
		status=CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
		next_retry_at=CASE WHEN attempts < max_attempts THEN $3::timestamptz ELSE next_retry_at END,
		last_error=$4, locked_until=NULL, claim_token=NULL, updated_at=statement_timestamp()
		WHERE id=$1::uuid AND claim_token=$2::uuid AND status='processing'
		AND locked_until > statement_timestamp()
		RETURNING status`, id, claimToken, next.UTC(), lastError).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", domain.ErrClaimLost
	}
	if err != nil {
		return "", databaseError("schedule webhook retry", err)
	}
	return status, nil
}

func (r *WebhookRepository) MarkFailed(ctx context.Context, id, claimToken, lastError string) error {
	if err := validateClaim(id, claimToken); err != nil {
		return err
	}
	tag, err := r.db.Exec(ctx, `UPDATE webhooks SET status='failed', last_error=$3,
		locked_until=NULL, claim_token=NULL, updated_at=statement_timestamp()
		WHERE id=$1::uuid AND claim_token=$2::uuid AND status='processing'
		AND locked_until > statement_timestamp()`, id, claimToken, lastError)
	return claimResult("mark webhook failed", tag, err)
}

// Истёкший захват возвращаем в очередь, если ещё остались попытки.
func (r *WebhookRepository) RecoverExpired(ctx context.Context, batchSize int32) (int64, error) {
	if batchSize < 1 || batchSize > 1000 {
		return 0, fmt.Errorf("%w: recovery batch must be between 1 and 1000", domain.ErrInvalidInput)
	}
	tag, err := r.db.Exec(ctx, `WITH expired AS (
		SELECT id FROM webhooks
		WHERE status='processing' AND locked_until <= statement_timestamp()
		ORDER BY locked_until, id FOR UPDATE SKIP LOCKED LIMIT $1
	)
	UPDATE webhooks AS w SET
		status=CASE WHEN w.attempts < w.max_attempts THEN 'pending' ELSE 'failed' END,
		next_retry_at=CASE WHEN w.attempts < w.max_attempts THEN statement_timestamp() ELSE w.next_retry_at END,
		locked_until=NULL, claim_token=NULL, last_error='delivery claim expired',
		updated_at=statement_timestamp()
	FROM expired e WHERE w.id=e.id`, batchSize)
	if err != nil {
		return 0, databaseError("recover expired webhooks", err)
	}
	return tag.RowsAffected(), nil
}

func scanWebhook(row pgx.Row, extra ...any) (*domain.Webhook, error) {
	var w domain.Webhook
	targets := []any{&w.ID, &w.IdempotencyKey, &w.URL, &w.Payload, &w.Status,
		&w.Attempts, &w.MaxAttempts, &w.NextRetryAt, &w.LockedUntil, &w.ClaimToken,
		&w.LastError, &w.CreatedAt, &w.UpdatedAt, &w.DeliveredAt}
	err := row.Scan(append(targets, extra...)...)
	if err != nil {
		return nil, err
	}
	return &w, nil
}

func validateUUID(value string) error {
	var uuid pgtype.UUID
	if err := uuid.Scan(value); err != nil || !uuid.Valid {
		return fmt.Errorf("%w: valid UUID is required", domain.ErrInvalidInput)
	}
	return nil
}

func validateClaim(id, token string) error {
	if err := validateUUID(id); err != nil {
		return err
	}
	return validateUUID(token)
}

func claimResult(operation string, tag pgconn.CommandTag, err error) error {
	if err != nil {
		return databaseError(operation, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrClaimLost
	}
	return nil
}

// Причину сохраняем для errors.Is/As, но не выводим её текст с данными запроса.
type dbError struct {
	operation string
	cause     error
}

func (e *dbError) Error() string { return e.operation + ": database operation failed" }
func (e *dbError) Unwrap() error { return e.cause }

func databaseError(operation string, err error) error {
	return &dbError{operation: operation, cause: err}
}
