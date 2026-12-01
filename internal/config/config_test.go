package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(func(key string) (string, bool) {
		return "postgres://localhost/webhook", key == "DATABASE_URL"
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.DBMaxConns != 10 || cfg.DBPingTimeout != 2*time.Second {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadRejectsInvalidSettings(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"DATABASE_URL", ""},
		{"WEBHOOK_SIGNING_SECRET", "too-short"},
		{"HTTP_ADDR", "localhost"},
		{"HTTP_ADDR", ":0"},
		{"HTTP_ADDR", ":65536"},
		{"DB_MAX_CONNS", "0"},
		{"DB_MAX_CONNS", "2147483648"},
		{"STARTUP_TIMEOUT", "wrong"},
		{"DB_PING_TIMEOUT", "0s"},
		{"DB_PING_TIMEOUT", "10.000000001s"},
		{"DB_PING_TIMEOUT", "15s"},
		{"DB_PING_TIMEOUT", "16s"},
		{"SHUTDOWN_TIMEOUT", "-1s"},
		{"LOG_LEVEL", "verbose"},
		{"WEBHOOK_ALLOWED_URLS", ""},
		{"WEBHOOK_ALLOWED_URLS", "http://receiver:8081/events,"},
		{"WEBHOOK_ALLOWED_CIDRS", ""},
		{"WEBHOOK_ALLOWED_CIDRS", "localhost"},
		{"WORKER_COUNT", "0"},
		{"WORKER_COUNT", "9"},
		{"DELIVERY_TIMEOUT", "0s"},
		{"WORKER_DB_TIMEOUT", "0s"},
		{"CLAIM_LEASE", "3s"},
		{"WORKER_POLL_INTERVAL", "1ns"},
		{"RECOVERY_INTERVAL", "0s"},
		{"RETRY_BASE_DELAY", "0s"},
		{"RETRY_MAX_DELAY", "500ms"},
		{"METRICS_POLL_INTERVAL", "0s"},
		{"METRICS_DB_TIMEOUT", "-1s"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			_, err := load(func(key string) (string, bool) {
				if key == tc.key {
					return tc.value, true
				}
				return "postgres://localhost/webhook", key == "DATABASE_URL"
			})
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected error for %s, got %v", tc.key, err)
			}
		})
	}
}

func TestLoadAcceptsMaximumReadinessTimeout(t *testing.T) {
	cfg, err := load(func(key string) (string, bool) {
		switch key {
		case "DATABASE_URL":
			return "postgres://localhost/webhook", true
		case "DB_PING_TIMEOUT":
			return MaxDBPingTimeout.String(), true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBPingTimeout != MaxDBPingTimeout || cfg.DBPingTimeout >= HTTPWriteTimeout {
		t.Fatal("readiness timeout must leave time to send the response")
	}
}

func TestLoadOverrides(t *testing.T) {
	settings := map[string]string{
		"DATABASE_URL": "postgres://localhost/custom", "HTTP_ADDR": "127.0.0.1:9000",
		"DB_MAX_CONNS": "3", "STARTUP_TIMEOUT": "7s", "DB_PING_TIMEOUT": "500ms",
		"SHUTDOWN_TIMEOUT": "8s", "LOG_LEVEL": "debug",
	}
	cfg, err := load(func(key string) (string, bool) { v, ok := settings[key]; return v, ok })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTPAddr != settings["HTTP_ADDR"] || cfg.DatabaseURL != settings["DATABASE_URL"] ||
		cfg.DBMaxConns != 3 || cfg.StartupTimeout != 7*time.Second || cfg.DBPingTimeout != 500*time.Millisecond ||
		cfg.ShutdownTimeout != 8*time.Second || cfg.LogLevel.String() != "DEBUG" {
		t.Fatalf("settings were not applied: %+v", cfg)
	}
}
