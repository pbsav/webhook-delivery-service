package domain

import (
	"encoding/json"
	"time"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusDelivered  Status = "delivered"
	StatusFailed     Status = "failed"
)

type Webhook struct {
	ID             string
	IdempotencyKey string
	URL            string
	Payload        json.RawMessage
	Status         Status
	Attempts       int32
	MaxAttempts    int32
	NextRetryAt    time.Time
	LockedUntil    *time.Time
	ClaimToken     *string
	LastError      *string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	DeliveredAt    *time.Time
}

type CreateWebhook struct {
	IdempotencyKey string
	URL            string
	Payload        json.RawMessage
	MaxAttempts    int32
}

type WebhookSummary struct {
	ID          string
	URL         string
	Status      Status
	Attempts    int32
	MaxAttempts int32
	CreatedAt   time.Time
	UpdatedAt   time.Time
	DeliveredAt *time.Time
}

type QueueSnapshot struct {
	Pending             int64
	Processing          int64
	Delivered           int64
	Failed              int64
	Due                 int64
	ExpiredClaims       int64
	OldestDueAgeSeconds float64
}

type Attempt struct {
	Number     int32      `json:"attempt"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Outcome    string     `json:"outcome"`
	HTTPStatus *int       `json:"http_status,omitempty"`
	DurationMS *int64     `json:"duration_ms,omitempty"`
	Error      *string    `json:"error,omitempty"`
}

type AttemptResult struct {
	Delivered   bool
	Retryable   bool
	HTTPStatus  *int
	Duration    time.Duration
	Reason      string
	NextRetryAt time.Time
}
