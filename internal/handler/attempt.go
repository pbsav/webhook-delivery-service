package handler

import (
	"context"
	"io"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func (h *WebhookHandler) Attempts(w http.ResponseWriter, r *http.Request) {
	query, err := urlQuery(r)
	if err != nil {
		writeAPIError(w, 400, "invalid_request", "invalid pagination")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	page, err := h.service.Attempts(ctx, chi.URLParam(r, "id"), query[0], query[1])
	if err != nil {
		h.serviceError(w, r, err)
		return
	}
	writeJSON(w, 200, page)
}

func (h *WebhookHandler) Retry(w http.ResponseWriter, r *http.Request) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || r.URL.RawQuery != "" {
		writeAPIError(w, 400, "invalid_request", "exactly one Idempotency-Key header and no query parameters are required")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1))
	if err != nil || len(body) != 0 {
		writeAPIError(w, 400, "invalid_request", "retry request must have an empty body")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), apiRequestTimeout)
	defer cancel()
	task, replay, err := h.service.Retry(ctx, chi.URLParam(r, "id"), keys[0])
	if err != nil {
		h.serviceError(w, r, err)
		return
	}
	status := http.StatusAccepted
	if replay {
		status = http.StatusOK
		w.Header().Set("Idempotency-Replayed", "true")
	}
	w.Header().Set("Location", "/api/v1/webhooks/"+task.ID)
	writeJSON(w, status, summary(task))
}
