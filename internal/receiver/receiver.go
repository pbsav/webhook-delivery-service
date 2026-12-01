package receiver

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/signature"
)

type Config struct {
	SigningSecret string
	Addr          string
	Status        int
	FailFirst     int64
	Delay         time.Duration
}

func LoadConfig() (Config, error) {
	value := func(key, fallback string) string {
		if v, ok := os.LookupEnv(key); ok {
			return v
		}
		return fallback
	}
	cfg := Config{Addr: value("RECEIVER_ADDR", ":8081"), SigningSecret: value("WEBHOOK_SIGNING_SECRET", "")}
	var err error
	cfg.Status, err = strconv.Atoi(value("RECEIVER_STATUS", "204"))
	if err != nil {
		return Config{}, fmt.Errorf("invalid RECEIVER_STATUS")
	}
	cfg.FailFirst, err = strconv.ParseInt(value("RECEIVER_FAIL_FIRST", "0"), 10, 64)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RECEIVER_FAIL_FIRST")
	}
	cfg.Delay, err = time.ParseDuration(value("RECEIVER_DELAY", "0s"))
	if err != nil {
		return Config{}, fmt.Errorf("invalid RECEIVER_DELAY")
	}
	_, port, err := net.SplitHostPort(cfg.Addr)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || n < 1 || n > 65535 {
		return Config{}, fmt.Errorf("RECEIVER_ADDR must have host:port format")
	}
	return cfg, validate(cfg)
}

func validate(cfg Config) error {
	if cfg.SigningSecret != "" && !signature.ValidSecret(cfg.SigningSecret) {
		return fmt.Errorf("WEBHOOK_SIGNING_SECRET must contain 32 to 4096 bytes")
	}
	if cfg.Status < 200 || cfg.Status > 599 {
		return fmt.Errorf("RECEIVER_STATUS must be between 200 and 599")
	}
	if cfg.FailFirst < 0 {
		return fmt.Errorf("RECEIVER_FAIL_FIRST must be nonnegative")
	}
	if cfg.Delay < 0 || cfg.Delay > time.Minute {
		return fmt.Errorf("RECEIVER_DELAY must be between 0s and 1m")
	}
	return nil
}

func NewHandler(cfg Config, logger *slog.Logger) (http.Handler, error) {
	if err := validate(cfg); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	var requests atomic.Int64
	var inFlight atomic.Int64
	router := http.NewServeMux()
	router.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(struct {
			Requests int64 `json:"requests"`
			InFlight int64 `json:"in_flight"`
		}{requests.Load(), inFlight.Load()})
	})
	router.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	router.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			var limit *http.MaxBytesError
			if errors.As(err, &limit) {
				w.WriteHeader(413)
			} else {
				w.WriteHeader(400)
			}
			return
		}
		if cfg.SigningSecret != "" && !signature.Verify(r.Header, body, cfg.SigningSecret, time.Now()) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		id := r.Header.Get("X-Webhook-ID")
		attempt, err := strconv.ParseInt(r.Header.Get("X-Webhook-Attempt"), 10, 32)
		if !json.Valid(body) || len(id) != 36 || err != nil || attempt < 1 {
			w.WriteHeader(400)
			return
		}
		number := requests.Add(1)
		inFlight.Add(1)
		defer inFlight.Add(-1)
		if cfg.Delay > 0 {
			timer := time.NewTimer(cfg.Delay)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
				return
			case <-timer.C:
			}
		}
		status := cfg.Status
		if number <= cfg.FailFirst {
			status = 503
		}
		w.Header().Set("X-Receiver-Request", strconv.FormatInt(number, 10))
		w.WriteHeader(status)
		logger.Info("test receiver request", "webhook_id", id, "attempt", attempt, "request", number, "status", status)
	})
	return router, nil
}
