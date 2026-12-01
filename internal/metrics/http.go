package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type HTTP struct {
	registry         *prometheus.Registry
	requests         *prometheus.CounterVec
	duration         *prometheus.HistogramVec
	deliveryAttempts prometheus.Counter
	deliveryDuration prometheus.Histogram
	deliveryResults  *prometheus.CounterVec
	recovered        prometheus.Counter
	eventLatency     prometheus.Histogram
}

func NewHTTP() *HTTP {
	m := &HTTP{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "webhook_http_requests_total", Help: "Completed HTTP requests."}, []string{"method", "route", "status"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "webhook_http_request_duration_seconds", Help: "HTTP request duration in seconds.", Buckets: prometheus.DefBuckets}, []string{"method", "route"}),
	}
	m.registry.MustRegister(m.requests, m.duration, collectors.NewGoCollector())
	m.deliveryAttempts = prometheus.NewCounter(prometheus.CounterOpts{Name: "webhook_delivery_attempts_total", Help: "Completed delivery send calls."})
	m.deliveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "webhook_delivery_duration_seconds", Help: "Duration of delivery send calls.", Buckets: prometheus.DefBuckets})
	m.deliveryResults = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "webhook_delivery_results_total", Help: "Persisted outcomes, lost claims and persistence errors."}, []string{"outcome"})
	m.recovered = prometheus.NewCounter(prometheus.CounterOpts{Name: "webhook_recovered_tasks_total", Help: "Expired claims recovered or failed."})
	m.registry.MustRegister(m.deliveryAttempts, m.deliveryDuration, m.deliveryResults, m.recovered)
	m.eventLatency = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "webhook_event_delivery_latency_seconds", Help: "Age since event creation when a successful delivery result is persisted.", Buckets: []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}})
	m.registry.MustRegister(m.eventLatency)
	return m
}

func (m *HTTP) Attempt(duration time.Duration) {
	m.deliveryAttempts.Inc()
	m.deliveryDuration.Observe(duration.Seconds())
}
func (m *HTTP) Result(outcome string) {
	switch outcome {
	case "delivered", "retry", "failed", "claim_lost", "persist_error":
	default:
		outcome = "unknown"
	}
	m.deliveryResults.WithLabelValues(outcome).Inc()
}
func (m *HTTP) Recovered(count int64) {
	if count > 0 {
		m.recovered.Add(float64(count))
	}
}

func (m *HTTP) Delivered(age time.Duration) { m.eventLatency.Observe(age.Seconds()) }

func (m *HTTP) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *HTTP) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		wrapped := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(wrapped, r)
		route := chi.RouteContext(r.Context()).RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		method := r.Method
		switch method {
		case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "CONNECT", "TRACE":
		default:
			method = "OTHER"
		}
		status := wrapped.Status()
		if status == 0 {
			status = http.StatusOK
		}
		m.requests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
		m.duration.WithLabelValues(method, route).Observe(time.Since(started).Seconds())
	})
}
