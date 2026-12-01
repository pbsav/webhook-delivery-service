package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

type repositoryStub struct {
	tasks     chan *domain.Webhook
	delivered func(context.Context, string, string) error
	retry     func(context.Context, string, string, time.Time, string) (domain.Status, error)
	failed    func(context.Context, string, string, string) error
	recover   func(context.Context, int32) (int64, error)
}

func (r repositoryStub) ClaimNext(ctx context.Context, _ time.Duration) (*domain.Webhook, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case task := <-r.tasks:
		return task, nil
	default:
		return nil, domain.ErrNoTask
	}
}
func (r repositoryStub) MarkDelivered(ctx context.Context, id, token string) error {
	return r.delivered(ctx, id, token)
}

func (r repositoryStub) CompleteAttempt(ctx context.Context, id, token string, result domain.AttemptResult) (domain.Status, error) {
	if result.Delivered {
		return domain.StatusDelivered, r.MarkDelivered(ctx, id, token)
	}
	if result.Retryable {
		return r.ScheduleRetry(ctx, id, token, result.NextRetryAt, result.Reason)
	}
	return domain.StatusFailed, r.MarkFailed(ctx, id, token, result.Reason)
}
func (r repositoryStub) ScheduleRetry(ctx context.Context, id, token string, next time.Time, reason string) (domain.Status, error) {
	return r.retry(ctx, id, token, next, reason)
}
func (r repositoryStub) MarkFailed(ctx context.Context, id, token, reason string) error {
	return r.failed(ctx, id, token, reason)
}
func (r repositoryStub) RecoverExpired(ctx context.Context, n int32) (int64, error) {
	if r.recover != nil {
		return r.recover(ctx, n)
	}
	return 0, nil
}

type senderFunc func(context.Context, *domain.Webhook) DeliveryResult

func (f senderFunc) Send(ctx context.Context, task *domain.Webhook) DeliveryResult {
	return f(ctx, task)
}

type observer struct{ results chan string }

func (o observer) Attempt(time.Duration)   {}
func (o observer) Result(value string)     { o.results <- value }
func (o observer) Recovered(int64)         {}
func (o observer) Delivered(time.Duration) {}

func testConfig() Config {
	return Config{Count: 4, PollInterval: time.Millisecond, ClaimLease: time.Second, RequestTimeout: 100 * time.Millisecond, DBTimeout: 100 * time.Millisecond, RecoveryInterval: time.Second, RecoveryBatch: 10, Retry: RetryPolicy{Base: time.Millisecond, Max: 10 * time.Millisecond}}
}
func queuedTask() *domain.Webhook {
	token := "claim-token"
	return &domain.Webhook{ID: deliveryID, ClaimToken: &token, Attempts: 1, MaxAttempts: 5}
}

func startPool(t *testing.T, p *Pool) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); p.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("worker pool did not stop")
		}
	})
	return cancel, done
}

func TestPoolLimitsConcurrency(t *testing.T) {
	tasks := make(chan *domain.Webhook, 12)
	for i := 0; i < 12; i++ {
		tasks <- queuedTask()
	}
	var active, maxActive atomic.Int32
	finished := make(chan struct{}, 12)
	repo := repositoryStub{tasks: tasks, delivered: func(context.Context, string, string) error { finished <- struct{}{}; return nil }}
	sender := senderFunc(func(ctx context.Context, _ *domain.Webhook) DeliveryResult {
		n := active.Add(1)
		for {
			old := maxActive.Load()
			if n <= old || maxActive.CompareAndSwap(old, n) {
				break
			}
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
		}
		active.Add(-1)
		return DeliveryResult{Delivered: true}
	})
	p, err := NewPool(repo, sender, testConfig(), slog.New(slog.NewJSONHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	startPool(t, p)
	for i := 0; i < 12; i++ {
		select {
		case <-finished:
		case <-time.After(2 * time.Second):
			t.Fatal("tasks not completed")
		}
	}
	if maxActive.Load() > 4 || maxActive.Load() < 2 {
		t.Fatalf("unexpected concurrency: %d", maxActive.Load())
	}
}

func TestPoolDrainsActiveDeliveryOnCancel(t *testing.T) {
	tasks := make(chan *domain.Webhook, 1)
	tasks <- queuedTask()
	started, release, persisted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	repo := repositoryStub{tasks: tasks, delivered: func(ctx context.Context, _ string, _ string) error {
		if ctx.Err() != nil {
			t.Error("persistence context canceled with stop signal")
		}
		close(persisted)
		return nil
	}}
	sender := senderFunc(func(ctx context.Context, _ *domain.Webhook) DeliveryResult {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return DeliveryResult{Delivered: true}
	})
	p, err := NewPool(repo, sender, testConfig(), slog.New(slog.NewJSONHandler(io.Discard, nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	cancel, done := startPool(t, p)
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("send did not start")
	}
	cancel()
	select {
	case <-done:
		close(release)
		t.Fatal("pool returned before active delivery finished")
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pool did not drain")
	}
	select {
	case <-persisted:
	default:
		t.Fatal("active result not persisted")
	}
}

func TestPoolResultPaths(t *testing.T) {
	for _, tc := range []struct {
		name     string
		result   DeliveryResult
		status   domain.Status
		writeErr error
		outcome  string
	}{
		{"retry", DeliveryResult{Retryable: true, Reason: "temporary"}, domain.StatusPending, nil, "retry"},
		{"exhausted", DeliveryResult{Retryable: true, Reason: "temporary"}, domain.StatusFailed, nil, "failed"},
		{"permanent", DeliveryResult{Reason: "permanent"}, "", nil, "failed"},
		{"stale", DeliveryResult{Delivered: true}, "", domain.ErrClaimLost, "claim_lost"},
		{"persist failure", DeliveryResult{Delivered: true}, "", errors.New("sensitive database error"), "persist_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tasks := make(chan *domain.Webhook, 1)
			tasks <- queuedTask()
			writes := atomic.Int32{}
			repo := repositoryStub{tasks: tasks,
				delivered: func(context.Context, string, string) error { writes.Add(1); return tc.writeErr },
				retry: func(ctx context.Context, id, token string, next time.Time, reason string) (domain.Status, error) {
					writes.Add(1)
					if next.IsZero() || reason != "temporary" {
						t.Error("invalid retry")
					}
					return tc.status, tc.writeErr
				},
				failed: func(context.Context, string, string, string) error { writes.Add(1); return tc.writeErr },
			}
			results := make(chan string, 1)
			p, err := NewPool(repo, senderFunc(func(context.Context, *domain.Webhook) DeliveryResult { return tc.result }), testConfig(), slog.New(slog.NewJSONHandler(io.Discard, nil)), observer{results})
			if err != nil {
				t.Fatal(err)
			}
			cancel, done := startPool(t, p)
			select {
			case outcome := <-results:
				if outcome != tc.outcome {
					t.Fatalf("outcome=%s", outcome)
				}
			case <-time.After(time.Second):
				t.Fatal("no result")
			}
			cancel()
			<-done
			if writes.Load() != 1 {
				t.Fatal("result was persisted or retried more than once")
			}
		})
	}
}
