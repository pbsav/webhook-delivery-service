package domain

import "errors"

var (
	ErrRetryConflict       = errors.New("only failed webhooks may be retried")
	ErrNotFound            = errors.New("webhook not found")
	ErrDuplicateKey        = errors.New("idempotency key already exists")
	ErrNoTask              = errors.New("no webhook ready for delivery")
	ErrClaimLost           = errors.New("delivery claim expired or no longer owned")
	ErrInvalidInput        = errors.New("invalid webhook input")
	ErrIdempotencyConflict = errors.New("idempotency key was used with different data")
)
