package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pbsav/webhook-delivery-service/internal/domain"
	repository "github.com/pbsav/webhook-delivery-service/internal/repository/postgres"
)

type stack struct {
	root, project, envFile, api, receiver string
	values                                map[string]string
	db                                    *pgxpool.Pool
	repo                                  *repository.WebhookRepository
	client                                *http.Client
}

type receiverStats struct {
	Requests int64 `json:"requests"`
	InFlight int64 `json:"in_flight"`
}

var composeEnabled = flag.Bool("compose", false, "run isolated Docker Compose failure scenarios")

func TestComposeFailureScenarios(t *testing.T) {
	if !*composeEnabled && os.Getenv("RUN_COMPOSE_E2E") != "1" {
		t.Skip("set RUN_COMPOSE_E2E=1 or pass -compose to run isolated Docker Compose failure scenarios")
	}
	s := newStack(t)
	for _, tc := range []struct {
		name     string
		status   string
		delay    string
		reason   string
		attempts int32
	}{
		{"http_503_exhausts_attempts", "503", "0s", "receiver HTTP status 503", 5},
		{"http_429_exhausts_attempts", "429", "0s", "receiver HTTP status 429", 5},
		{"permanent_400_stops_immediately", "400", "0s", "receiver HTTP status 400", 1},
		{"timeouts_exhaust_attempts", "204", "2s", "delivery timeout", 5},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			s.reset(t, map[string]string{"RECEIVER_STATUS": tc.status, "RECEIVER_DELAY": tc.delay})
			id := s.create(t)
			event := s.waitEvent(t, id, 8*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusFailed })
			if event.Attempts != tc.attempts || event.LastError == nil || *event.LastError != tc.reason || event.ClaimToken != nil || event.LockedUntil != nil {
				t.Fatalf("unexpected failed state: %+v", event)
			}
			stats := s.stats(t)
			if tc.delay == "0s" && stats.Requests != int64(tc.attempts) || tc.delay != "0s" && (stats.Requests < 1 || stats.Requests > int64(tc.attempts)) {
				t.Fatalf("received=%d attempts=%d", stats.Requests, tc.attempts)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, err := s.repo.ClaimNext(ctx, time.Second); !errors.Is(err, domain.ErrNoTask) {
				t.Fatalf("terminal task remained eligible: %v", err)
			}
		}) {
			t.FailNow()
		}
	}
	if !t.Run("unavailable_receiver_exhausts_attempts", func(t *testing.T) {
		s.reset(t, nil)
		s.compose(t, "stop", "receiver")
		id := s.create(t)
		event := s.waitEvent(t, id, 10*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusFailed })
		if event.Attempts != 5 || event.LastError == nil || (*event.LastError != "delivery network error" && *event.LastError != "delivery timeout") {
			t.Fatal("unexpected unavailable-receiver result")
		}
		s.compose(t, "start", "receiver")
		s.refreshAddresses(t)
		s.waitHTTP(t, s.receiver+"/health")
		if s.stats(t).Requests != 0 {
			t.Fatal("unavailable receiver unexpectedly received an event")
		}
	}) {
		t.FailNow()
	}
	if !t.Run("sigkill_restart_and_old_token", func(t *testing.T) {
		s.reset(t, map[string]string{"DELIVERY_TIMEOUT": "4s", "CLAIM_LEASE": "6s", "SHUTDOWN_TIMEOUT": "6s", "RECEIVER_DELAY": "2s"})
		id := s.create(t)
		old := s.waitEvent(t, id, 3*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusProcessing && s.stats(t).InFlight == 1 })
		if old.Attempts != 1 || old.ClaimToken == nil {
			t.Fatal("missing initial claim")
		}
		container := strings.TrimSpace(s.compose(t, "ps", "-q", "app"))
		s.compose(t, "kill", "-s", "SIGKILL", "app")
		if code := strings.TrimSpace(s.docker(t, "inspect", "--format", "{{.State.ExitCode}}", container)); code != "137" {
			t.Fatalf("not a SIGKILL exit: %s", code)
		}
		stalled := s.get(t, id)
		if stalled.Status != domain.StatusProcessing || stalled.Attempts != 1 || stalled.ClaimToken == nil || *stalled.ClaimToken != *old.ClaimToken {
			t.Fatal("crash did not leave the original claim in PostgreSQL")
		}
		s.compose(t, "start", "app")
		s.refreshAddresses(t)
		s.waitHTTP(t, s.api+"/ready")
		newClaim := s.waitEvent(t, id, 10*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusProcessing && w.Attempts == 2 })
		if newClaim.ClaimToken == nil || *newClaim.ClaimToken == *old.ClaimToken {
			t.Fatal("restarted worker reused the old claim token")
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.repo.MarkDelivered(ctx, id, *old.ClaimToken); !errors.Is(err, domain.ErrClaimLost) {
			t.Fatalf("old worker could write over new ownership: %v", err)
		}
		delivered := s.waitEvent(t, id, 5*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusDelivered })
		if delivered.Attempts != 2 || s.stats(t).Requests != 2 {
			t.Fatal("restart did not deliver the same event on attempt two")
		}
	}) {
		t.FailNow()
	}
	if !t.Run("sigterm_drains_active_delivery", func(t *testing.T) {
		s.reset(t, map[string]string{"DELIVERY_TIMEOUT": "4s", "CLAIM_LEASE": "6s", "SHUTDOWN_TIMEOUT": "6s", "RECEIVER_DELAY": "2s"})
		id := s.create(t)
		s.waitEvent(t, id, 3*time.Second, func(w *domain.Webhook) bool { return w.Status == domain.StatusProcessing && s.stats(t).InFlight == 1 })
		container := strings.TrimSpace(s.compose(t, "ps", "-q", "app"))
		s.compose(t, "stop", "app")
		if code := strings.TrimSpace(s.docker(t, "inspect", "--format", "{{.State.ExitCode}}", container)); code != "0" {
			t.Fatalf("graceful exit code=%s", code)
		}
		event := s.get(t, id)
		if event.Status != domain.StatusDelivered || event.Attempts != 1 || event.DeliveredAt == nil {
			t.Fatal("SIGTERM discarded an active delivery")
		}
	}) {
		t.FailNow()
	}
}

func newStack(t *testing.T) *stack {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	s := &stack{root: root, project: "webhook-e2e-" + hex.EncodeToString(suffix[:]), values: make(map[string]string), client: &http.Client{Timeout: 2 * time.Second}}
	s.envFile = filepath.Join(t.TempDir(), "empty.env")
	if err := os.WriteFile(s.envFile, nil, 0600); err != nil {
		t.Fatal(err)
	}
	s.values["DELIVERY_NETWORK_SUBNET"] = s.availableSubnet(t)
	s.values["WEBHOOK_ALLOWED_CIDRS"] = s.values["DELIVERY_NETWORK_SUBNET"]
	for key, value := range map[string]string{"POSTGRES_USER": "webhook_test", "POSTGRES_PASSWORD": "webhook_test_local", "POSTGRES_DB": "webhook_test", "POSTGRES_PORT": "0", "HTTP_PORT": "0", "RECEIVER_PORT": "0", "WEBHOOK_ALLOWED_URLS": "http://receiver:8081/events"} {
		s.values[key] = value
	}
	s.defaults()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if t.Failed() {
			logs, _ := s.command(ctx, "compose", s.composeArgs("logs", "--no-color", "--tail", "60")...)
			t.Logf("Compose logs:\n%s", logs)
		}
		ctx2, cancel2 := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel2()
		output, err := s.command(ctx2, "compose", s.composeArgs("down", "--volumes", "--remove-orphans")...)
		if err != nil {
			t.Errorf("cleanup of owned project %s failed: %v\n%s", s.project, err, output)
		}
	})
	s.compose(t, "up", "--build", "-d")
	s.refreshAddresses(t)
	s.waitHTTP(t, s.api+"/ready")
	s.waitHTTP(t, s.receiver+"/health")
	port := s.port(t, "postgres", 5432)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dsn := "postgres://webhook_test:webhook_test_local@127.0.0.1:" + port + "/webhook_test?sslmode=disable"
	s.db, err = pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal("cannot open isolated test database")
	}
	t.Cleanup(s.db.Close)
	if err := s.db.Ping(ctx); err != nil {
		t.Fatal("isolated PostgreSQL is not reachable")
	}
	s.repo = repository.NewWebhookRepository(s.db)
	return s
}

func (s *stack) defaults() {
	s.values["WEBHOOK_SIGNING_SECRET"] = "webhook_local_signing_secret_32_bytes"
	for key, value := range map[string]string{"WORKER_COUNT": "2", "DELIVERY_TIMEOUT": "250ms", "WORKER_DB_TIMEOUT": "500ms", "CLAIM_LEASE": "2s", "SHUTDOWN_TIMEOUT": "2s", "WORKER_POLL_INTERVAL": "10ms", "RECOVERY_INTERVAL": "50ms", "RETRY_BASE_DELAY": "40ms", "RETRY_MAX_DELAY": "80ms", "RECEIVER_STATUS": "204", "RECEIVER_DELAY": "0s", "RECEIVER_FAIL_FIRST": "0", "DB_MAX_CONNS": "10", "DB_PING_TIMEOUT": "2s", "STARTUP_TIMEOUT": "10s", "LOG_LEVEL": "info"} {
		s.values[key] = value
	}
}

func (s *stack) reset(t *testing.T, overrides map[string]string) {
	t.Helper()
	s.compose(t, "stop", "app")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := s.db.Exec(ctx, "TRUNCATE webhooks, delivery_attempts, webhook_retries"); err != nil {
		t.Fatal(err)
	}
	s.defaults()
	for key, value := range overrides {
		s.values[key] = value
	}
	s.compose(t, "up", "--no-deps", "-d", "--force-recreate", "receiver", "app")
	s.refreshAddresses(t)
	s.waitHTTP(t, s.api+"/ready")
	s.waitHTTP(t, s.receiver+"/health")
}

func (s *stack) composeArgs(args ...string) []string {
	base := []string{"--env-file", s.envFile, "--file", filepath.Join(s.root, "docker-compose.yml"), "--project-name", s.project}
	return append(base, args...)
}

func (s *stack) command(ctx context.Context, verb string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, "docker", append([]string{verb}, args...)...)
	command.Dir = s.root
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, overridden := s.values[strings.ToUpper(key)]; !overridden {
			command.Env = append(command.Env, entry)
		}
	}
	for key, value := range s.values {
		command.Env = append(command.Env, key+"="+value)
	}
	data, err := command.CombinedOutput()
	return string(data), err
}

func (s *stack) compose(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	output, err := s.command(ctx, "compose", s.composeArgs(args...)...)
	if err != nil {
		t.Fatalf("docker compose %s: %v\n%s", strings.Join(args, " "), err, output)
	}
	return output
}

func (s *stack) docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	output, err := s.command(ctx, args[0], args[1:]...)
	if err != nil {
		t.Fatalf("docker: %v\n%s", err, output)
	}
	return output
}

func (s *stack) availableSubnet(t *testing.T) string {
	t.Helper()
	ids := strings.Fields(s.docker(t, "network", "ls", "-q"))
	var networks []struct {
		IPAM struct{ Config []struct{ Subnet string } }
	}
	if len(ids) > 0 {
		data := s.docker(t, append([]string{"network", "inspect"}, ids...)...)
		if err := json.Unmarshal([]byte(data), &networks); err != nil {
			t.Fatal(err)
		}
	}
	for _, base := range []string{"172.30", "172.31", "10.250", "10.251"} {
		for i := 1; i < 255; i++ {
			candidate := netip.MustParsePrefix(fmt.Sprintf("%s.%d.0/24", base, i))
			available := true
			for _, network := range networks {
				for _, config := range network.IPAM.Config {
					if prefix, err := netip.ParsePrefix(config.Subnet); err == nil && candidate.Overlaps(prefix) {
						available = false
					}
				}
			}
			if available {
				return candidate.String()
			}
		}
	}
	t.Fatal("no unused subnet found for isolated e2e network")
	return ""
}

func (s *stack) port(t *testing.T, service string, internal int) string {
	t.Helper()
	published := strings.TrimSpace(s.compose(t, "port", service, strconv.Itoa(internal)))
	_, port, found := strings.Cut(published, "127.0.0.1:")
	if !found {
		t.Fatalf("expected loopback port, got %q", published)
	}
	return port
}

func (s *stack) refreshAddresses(t *testing.T) {
	s.api = "http://127.0.0.1:" + s.port(t, "app", 8080)
	s.receiver = "http://127.0.0.1:" + s.port(t, "receiver", 8081)
}

func (s *stack) waitHTTP(t *testing.T, address string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		response, err := s.client.Get(address)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == 200 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("endpoint did not become ready: %s", address)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *stack) create(t *testing.T) string {
	t.Helper()
	request, err := http.NewRequest("POST", s.api+"/api/v1/webhooks", strings.NewReader(`{"url":"http://receiver:8081/events","payload":{"event":"failure.test"}}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "case-"+strconv.FormatInt(time.Now().UnixNano(), 10))
	response, err := s.client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != 202 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		t.Fatalf("create=%d %s", response.StatusCode, body)
	}
	var result struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil || result.ID == "" {
		t.Fatal("invalid create response")
	}
	return result.ID
}

func (s *stack) get(t *testing.T, id string) *domain.Webhook {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	event, err := s.repo.GetByID(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return event
}

func (s *stack) waitEvent(t *testing.T, id string, timeout time.Duration, predicate func(*domain.Webhook) bool) *domain.Webhook {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		event := s.get(t, id)
		if predicate(event) {
			return event
		}
		if time.Now().After(deadline) {
			t.Fatalf("event did not reach expected state: status=%s attempts=%d", event.Status, event.Attempts)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *stack) stats(t *testing.T) receiverStats {
	t.Helper()
	response, err := s.client.Get(s.receiver + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var stats receiverStats
	if response.StatusCode != 200 {
		t.Fatalf("stats=%d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	return stats
}
