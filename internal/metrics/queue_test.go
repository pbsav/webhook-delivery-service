package metrics

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

type queueSourceFunc func(context.Context) (domain.QueueSnapshot, error)

func (f queueSourceFunc) QueueSnapshot(ctx context.Context) (domain.QueueSnapshot, error) {
	return f(ctx)
}

func gauge(t *testing.T, m *HTTP, name, status string) float64 {
	t.Helper()
	families, err := m.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name {
			for _, metric := range family.Metric {
				if status == "" {
					return metric.GetGauge().GetValue()
				}
				for _, label := range metric.Label {
					if label.GetName() == "status" && label.GetValue() == status {
						return metric.GetGauge().GetValue()
					}
				}
			}
		}
	}
	t.Fatalf("missing gauge %s %s", name, status)
	return 0
}

func TestQueueScrapesAreCachedAndFailureKeepsLastSnapshot(t *testing.T) {
	m := NewHTTP()
	calls := 0
	fail := false
	q, err := m.TrackQueue(queueSourceFunc(func(ctx context.Context) (domain.QueueSnapshot, error) {
		calls++
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("missing sampling deadline")
		}
		if fail {
			return domain.QueueSnapshot{}, errors.New("private database details")
		}
		return domain.QueueSnapshot{Pending: 3, Processing: 1, Due: 2, OldestDueAgeSeconds: 7}, nil
	}), time.Second, time.Second, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if gauge(t, m, "webhook_queue_snapshot_success", "") != 0 || calls != 0 {
		t.Fatal("initial state must be unknown without querying during scrape")
	}
	q.sample(context.Background())
	if gauge(t, m, "webhook_queue_tasks", "pending") != 3 || gauge(t, m, "webhook_queue_due_tasks", "") != 2 || gauge(t, m, "webhook_queue_snapshot_success", "") != 1 || calls != 1 {
		t.Fatal("invalid cached sample")
	}
	lastSuccess := gauge(t, m, "webhook_queue_snapshot_timestamp_seconds", "")
	if lastSuccess <= 0 || calls != 1 {
		t.Fatal("scrape triggered SQL")
	}
	fail = true
	q.sample(context.Background())
	if gauge(t, m, "webhook_queue_snapshot_success", "") != 0 || gauge(t, m, "webhook_queue_tasks", "pending") != 3 || gauge(t, m, "webhook_queue_snapshot_timestamp_seconds", "") != lastSuccess {
		t.Fatal("sampling failure falsely reset queue or timestamp")
	}
}

func TestQueueMonitorStopsAndCancelsQuery(t *testing.T) {
	m := NewHTTP()
	started := make(chan struct{})
	q, err := m.TrackQueue(queueSourceFunc(func(ctx context.Context) (domain.QueueSnapshot, error) {
		close(started)
		<-ctx.Done()
		return domain.QueueSnapshot{}, ctx.Err()
	}), time.Second, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); q.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("sampling did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("monitor did not stop")
	}
}
