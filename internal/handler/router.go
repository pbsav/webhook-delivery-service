package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/pbsav/webhook-delivery-service/internal/metrics"
)

type ReadinessCheck func(context.Context) error

type Routes struct {
	Webhooks *WebhookHandler
	Metrics  *metrics.HTTP
}

func NewRouter(check ReadinessCheck, timeout time.Duration, routes Routes) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-ID", middleware.GetReqID(r.Context()))
			next.ServeHTTP(w, r)
		})
	})
	if routes.Metrics != nil {
		r.Use(routes.Metrics.Middleware)
	}
	r.Use(middleware.Recoverer)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) { writeAPIError(w, 404, "not_found", "route not found") })
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeAPIError(w, 405, "method_not_allowed", "method not allowed")
	})
	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		writeStatus(w, http.StatusOK, "ok")
	})
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := check(ctx); err != nil {
			writeStatus(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
		writeStatus(w, http.StatusOK, "ready")
	})
	if routes.Webhooks != nil {
		r.Post("/api/v1/webhooks", routes.Webhooks.Create)
		r.Get("/api/v1/webhooks", routes.Webhooks.List)
		r.Get("/api/v1/webhooks/{id}", routes.Webhooks.Get)
		r.Get("/api/v1/webhooks/{id}/attempts", routes.Webhooks.Attempts)
		r.Post("/api/v1/webhooks/{id}/retry", routes.Webhooks.Retry)
	}
	if routes.Metrics != nil {
		r.Get("/metrics", routes.Metrics.Handler().ServeHTTP)
	}
	return r
}
