package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/signature"
)

// Оставляем время на HTTP-ответ после таймаута проверки БД.
const HTTPWriteTimeout = 15 * time.Second
const MaxDBPingTimeout = HTTPWriteTimeout - 5*time.Second

type Config struct {
	SigningSecret       string
	HTTPAddr            string
	DatabaseURL         string
	DBMaxConns          int32
	StartupTimeout      time.Duration
	DBPingTimeout       time.Duration
	ShutdownTimeout     time.Duration
	LogLevel            slog.Level
	AllowedWebhookURLs  []string
	AllowedWebhookCIDRs []netip.Prefix
	WorkerCount         int
	DeliveryTimeout     time.Duration
	WorkerDBTimeout     time.Duration
	ClaimLease          time.Duration
	WorkerPollInterval  time.Duration
	RecoveryInterval    time.Duration
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	MetricsPollInterval time.Duration
	MetricsDBTimeout    time.Duration
}

func Load() (Config, error) {
	return load(os.LookupEnv)
}

func load(lookup func(string) (string, bool)) (Config, error) {
	value := func(key, fallback string) string {
		if v, ok := lookup(key); ok {
			return v
		}
		return fallback
	}
	cfg := Config{
		SigningSecret: value("WEBHOOK_SIGNING_SECRET", ""),
		HTTPAddr:      value("HTTP_ADDR", ":8080"),
		DatabaseURL:   value("DATABASE_URL", ""),
	}
	if cfg.SigningSecret != "" && !signature.ValidSecret(cfg.SigningSecret) {
		return Config{}, fmt.Errorf("WEBHOOK_SIGNING_SECRET must contain 32 to 4096 bytes")
	}
	for _, endpoint := range strings.Split(value("WEBHOOK_ALLOWED_URLS", "http://receiver:8081/events"), ",") {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint == "" {
			return Config{}, fmt.Errorf("WEBHOOK_ALLOWED_URLS must contain a nonempty comma-separated list")
		}
		cfg.AllowedWebhookURLs = append(cfg.AllowedWebhookURLs, endpoint)
	}
	for _, raw := range strings.Split(value("WEBHOOK_ALLOWED_CIDRS", "172.30.20.0/24"), ",") {
		prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil || prefix.Addr().Is4In6() {
			return Config{}, fmt.Errorf("WEBHOOK_ALLOWED_CIDRS must contain valid IPv4 or IPv6 CIDRs")
		}
		cfg.AllowedWebhookCIDRs = append(cfg.AllowedWebhookCIDRs, prefix.Masked())
	}
	count, err := strconv.Atoi(value("WORKER_COUNT", "4"))
	if err != nil || count < 1 || count > 8 {
		return Config{}, fmt.Errorf("WORKER_COUNT must be between 1 and 8")
	}
	cfg.WorkerCount = count
	_, port, err := net.SplitHostPort(cfg.HTTPAddr)
	if err != nil {
		return Config{}, fmt.Errorf("HTTP_ADDR must have host:port format")
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return Config{}, fmt.Errorf("HTTP_ADDR port must be between 1 and 65535")
	}
	if strings.TrimSpace(cfg.DatabaseURL) == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}
	maxConns, err := strconv.ParseInt(value("DB_MAX_CONNS", "10"), 10, 32)
	if err != nil || maxConns < 1 {
		return Config{}, fmt.Errorf("DB_MAX_CONNS must be a positive 32-bit integer")
	}
	cfg.DBMaxConns = int32(maxConns)
	for _, setting := range []struct {
		key      string
		fallback string
		target   *time.Duration
	}{
		{"STARTUP_TIMEOUT", "10s", &cfg.StartupTimeout},
		{"DB_PING_TIMEOUT", "2s", &cfg.DBPingTimeout},
		{"SHUTDOWN_TIMEOUT", "10s", &cfg.ShutdownTimeout},
		{"DELIVERY_TIMEOUT", "3s", &cfg.DeliveryTimeout},
		{"WORKER_DB_TIMEOUT", "2s", &cfg.WorkerDBTimeout},
		{"CLAIM_LEASE", "15s", &cfg.ClaimLease},
		{"WORKER_POLL_INTERVAL", "250ms", &cfg.WorkerPollInterval},
		{"RECOVERY_INTERVAL", "5s", &cfg.RecoveryInterval},
		{"RETRY_BASE_DELAY", "1s", &cfg.RetryBaseDelay},
		{"RETRY_MAX_DELAY", "1m", &cfg.RetryMaxDelay},
		{"METRICS_POLL_INTERVAL", "5s", &cfg.MetricsPollInterval},
		{"METRICS_DB_TIMEOUT", "2s", &cfg.MetricsDBTimeout},
	} {
		d, err := time.ParseDuration(value(setting.key, setting.fallback))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("%s must be a positive duration (for example 2s)", setting.key)
		}
		*setting.target = d
	}
	if cfg.DBPingTimeout > MaxDBPingTimeout {
		return Config{}, fmt.Errorf("DB_PING_TIMEOUT must not exceed %s (HTTP write timeout is %s)", MaxDBPingTimeout, HTTPWriteTimeout)
	}
	if cfg.MetricsPollInterval < 10*time.Millisecond {
		return Config{}, fmt.Errorf("METRICS_POLL_INTERVAL must be at least 10ms")
	}
	if cfg.MetricsDBTimeout < time.Millisecond {
		return Config{}, fmt.Errorf("METRICS_DB_TIMEOUT must be at least 1ms")
	}
	for _, setting := range []struct {
		key   string
		value time.Duration
	}{
		{"DELIVERY_TIMEOUT", cfg.DeliveryTimeout}, {"WORKER_DB_TIMEOUT", cfg.WorkerDBTimeout},
		{"WORKER_POLL_INTERVAL", cfg.WorkerPollInterval}, {"RECOVERY_INTERVAL", cfg.RecoveryInterval}, {"RETRY_BASE_DELAY", cfg.RetryBaseDelay},
	} {
		if setting.value < time.Millisecond {
			return Config{}, fmt.Errorf("%s must be at least 1ms", setting.key)
		}
	}
	if cfg.RetryMaxDelay < cfg.RetryBaseDelay {
		return Config{}, fmt.Errorf("RETRY_MAX_DELAY must be at least RETRY_BASE_DELAY")
	}
	if !fitsDelivery(cfg.ClaimLease, cfg.DeliveryTimeout, cfg.WorkerDBTimeout) {
		return Config{}, fmt.Errorf("CLAIM_LEASE must cover DELIVERY_TIMEOUT, WORKER_DB_TIMEOUT and a 1s margin")
	}
	if !fitsDelivery(cfg.ShutdownTimeout, cfg.DeliveryTimeout, cfg.WorkerDBTimeout) {
		return Config{}, fmt.Errorf("SHUTDOWN_TIMEOUT must cover DELIVERY_TIMEOUT, WORKER_DB_TIMEOUT and a 1s margin")
	}
	switch value("LOG_LEVEL", "info") {
	case "debug":
		cfg.LogLevel = slog.LevelDebug
	case "info":
		cfg.LogLevel = slog.LevelInfo
	case "warn":
		cfg.LogLevel = slog.LevelWarn
	case "error":
		cfg.LogLevel = slog.LevelError
	default:
		return Config{}, fmt.Errorf("LOG_LEVEL must be debug, info, warn or error")
	}
	return cfg, nil
}

func fitsDelivery(total, request, database time.Duration) bool {
	return total > request && total-request > database && total-request-database >= time.Second
}
