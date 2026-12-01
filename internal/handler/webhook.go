package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/logsafe"
	"github.com/pbsav/webhook-delivery-service/internal/service"
)

const MaxRequestBodyBytes = 1 << 20
const apiRequestTimeout = 5 * time.Second

type WebhookService interface {
	Attempts(context.Context, string, int32, int32) (service.AttemptPage, error)
	Retry(context.Context, string, string) (*domain.Webhook, bool, error)
	Create(context.Context, string, string, json.RawMessage) (*domain.Webhook, bool, error)
	GetByID(context.Context, string) (*domain.Webhook, error)
	List(context.Context, int32, int32) (service.WebhookPage, error)
}

type WebhookHandler struct {
	service WebhookService
	logger  *slog.Logger
}

func NewWebhookHandler(service WebhookService, logger *slog.Logger) *WebhookHandler {
	return &WebhookHandler{service: service, logger: logger}
}

func (h *WebhookHandler) Create(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeAPIError(w, 415, "unsupported_media_type", "Content-Type must be application/json")
		return
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 {
		writeAPIError(w, 400, "invalid_request", "exactly one Idempotency-Key header is required")
		return
	}
	if r.ContentLength > MaxRequestBodyBytes {
		writeAPIError(w, 413, "body_too_large", "request body exceeds 1 MiB")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var input struct {
		URL     string          `json:"url"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := decoder.Decode(&input); err != nil {
		h.badBody(w, err)
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		h.badBody(w, err)
		return
	}
	task, replayed, err := h.service.Create(ctx, keys[0], input.URL, input.Payload)
	if err != nil {
		h.serviceError(w, r, err)
		return
	}
	status := http.StatusAccepted
	if replayed {
		status = http.StatusOK
		w.Header().Set("Idempotency-Replayed", "true")
	}
	w.Header().Set("Location", "/api/v1/webhooks/"+task.ID)
	writeJSON(w, status, struct {
		ID       string        `json:"id"`
		Status   domain.Status `json:"status"`
		Attempts int32         `json:"attempts"`
	}{task.ID, task.Status, task.Attempts})
}

func (h *WebhookHandler) Get(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	task, err := h.service.GetByID(ctx, chi.URLParam(r, "id"))
	if err != nil {
		h.serviceError(w, r, err)
		return
	}
	writeJSON(w, 200, struct {
		webhookSummary
		Payload     json.RawMessage `json:"payload"`
		NextRetryAt time.Time       `json:"next_retry_at"`
	}{summary(task), task.Payload, task.NextRetryAt})
}

func (h *WebhookHandler) List(w http.ResponseWriter, r *http.Request) {
	query, err := urlQuery(r)
	if err != nil {
		writeAPIError(w, 400, "invalid_request", "use limit=1..100 and a nonnegative offset")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	page, err := h.service.List(ctx, query[0], query[1])
	if err != nil {
		h.serviceError(w, r, err)
		return
	}
	items := make([]webhookSummary, 0, len(page.Items))
	for _, task := range page.Items {
		items = append(items, webhookSummary{task.ID, task.URL, task.Status, task.Attempts, task.MaxAttempts, task.CreatedAt, task.UpdatedAt, task.DeliveredAt})
	}
	writeJSON(w, 200, struct {
		Items   []webhookSummary `json:"items"`
		Limit   int32            `json:"limit"`
		Offset  int32            `json:"offset"`
		HasMore bool             `json:"has_more"`
	}{items, page.Limit, page.Offset, page.HasMore})
}

func urlQuery(r *http.Request) ([2]int32, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return [2]int32{}, err
	}
	result := [2]int32{20, 0}
	for key, items := range values {
		index := 0
		switch key {
		case "limit":
		case "offset":
			index = 1
		default:
			return result, domain.ErrInvalidInput
		}
		if len(items) != 1 {
			return result, domain.ErrInvalidInput
		}
		n, err := strconv.ParseInt(items[0], 10, 32)
		if err != nil {
			return result, err
		}
		result[index] = int32(n)
	}
	if result[0] < 1 || result[0] > 100 || result[1] < 0 {
		return result, domain.ErrInvalidInput
	}
	return result, nil
}

type webhookSummary struct {
	ID          string        `json:"id"`
	URL         string        `json:"url"`
	Status      domain.Status `json:"status"`
	Attempts    int32         `json:"attempts"`
	MaxAttempts int32         `json:"max_attempts"`
	CreatedAt   time.Time     `json:"created_at"`
	UpdatedAt   time.Time     `json:"updated_at"`
	DeliveredAt *time.Time    `json:"delivered_at,omitempty"`
}

func summary(task *domain.Webhook) webhookSummary {
	return webhookSummary{task.ID, task.URL, task.Status, task.Attempts, task.MaxAttempts, task.CreatedAt, task.UpdatedAt, task.DeliveredAt}
}

func (h *WebhookHandler) badBody(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeAPIError(w, 413, "body_too_large", "request body exceeds 1 MiB")
		return
	}
	writeAPIError(w, 400, "invalid_json", "body must contain one JSON object with url and payload")
}

func (h *WebhookHandler) serviceError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		writeAPIError(w, 400, "invalid_request", "request validation failed")
	case errors.Is(err, domain.ErrNotFound):
		writeAPIError(w, 404, "not_found", "webhook not found")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		writeAPIError(w, 409, "idempotency_conflict", "Idempotency-Key was used with different data")
	case errors.Is(err, domain.ErrRetryConflict):
		writeAPIError(w, 409, "retry_conflict", "only failed webhooks may be retried")
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, 504, "request_timeout", "database operation timed out")
	case errors.Is(err, context.Canceled):
		writeAPIError(w, 408, "request_canceled", "request was canceled")
	default:
		h.logger.Error("webhook request failed", "request_id", middleware.GetReqID(r.Context()), logsafe.Error(err))
		writeAPIError(w, 500, "internal_error", "internal server error")
	}
}
