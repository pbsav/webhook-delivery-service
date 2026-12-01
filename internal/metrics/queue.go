package metrics

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/logsafe"
	"github.com/prometheus/client_golang/prometheus"
)

type QueueSource interface {
	QueueSnapshot(context.Context) (domain.QueueSnapshot, error)
}

type queueState struct {
	snapshot                       domain.QueueSnapshot
	success, lastSuccess, duration float64
}

// Scrape читает кэш, чтобы каждый запрос метрик не нагружал БД.
type QueueMonitor struct {
	source                                                    QueueSource
	interval, timeout                                         time.Duration
	logger                                                    *slog.Logger
	state                                                     atomic.Pointer[queueState]
	tasks, due, expired, oldest, success, timestamp, duration *prometheus.Desc
}

func (m *HTTP) TrackQueue(source QueueSource, interval, timeout time.Duration, logger *slog.Logger) (*QueueMonitor, error) {
	if source == nil || interval <= 0 || timeout <= 0 {
		return nil, fmt.Errorf("queue monitoring requires a source and positive durations")
	}
	if logger == nil {
		logger = slog.Default()
	}
	desc := func(name, help string) *prometheus.Desc { return prometheus.NewDesc(name, help, nil, nil) }
	q := &QueueMonitor{source: source, interval: interval, timeout: timeout, logger: logger,
		tasks:     prometheus.NewDesc("webhook_queue_tasks", "Global database tasks by status; do not sum across replicas.", []string{"status"}, nil),
		due:       desc("webhook_queue_due_tasks", "Pending tasks eligible for delivery at sample time."),
		expired:   desc("webhook_queue_expired_claims", "Expired processing claims at sample time."),
		oldest:    desc("webhook_queue_oldest_due_age_seconds", "Seconds since the oldest pending task became due."),
		success:   desc("webhook_queue_snapshot_success", "Whether the last queue sampling succeeded."),
		timestamp: desc("webhook_queue_snapshot_timestamp_seconds", "Unix timestamp of the last successful queue sample."),
		duration:  desc("webhook_queue_snapshot_duration_seconds", "Duration of the last queue sampling attempt."),
	}
	q.state.Store(&queueState{})
	if err := m.registry.Register(q); err != nil {
		return nil, err
	}
	return q, nil
}

func (q *QueueMonitor) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{q.tasks, q.due, q.expired, q.oldest, q.success, q.timestamp, q.duration} {
		ch <- d
	}
}

func (q *QueueMonitor) Collect(ch chan<- prometheus.Metric) {
	state := q.state.Load()
	for _, item := range []struct {
		status string
		count  int64
	}{{"pending", state.snapshot.Pending}, {"processing", state.snapshot.Processing}, {"delivered", state.snapshot.Delivered}, {"failed", state.snapshot.Failed}} {
		ch <- prometheus.MustNewConstMetric(q.tasks, prometheus.GaugeValue, float64(item.count), item.status)
	}
	for _, item := range []struct {
		desc  *prometheus.Desc
		value float64
	}{{q.due, float64(state.snapshot.Due)}, {q.expired, float64(state.snapshot.ExpiredClaims)}, {q.oldest, state.snapshot.OldestDueAgeSeconds}, {q.success, state.success}, {q.timestamp, state.lastSuccess}, {q.duration, state.duration}} {
		ch <- prometheus.MustNewConstMetric(item.desc, prometheus.GaugeValue, item.value)
	}
}

func (q *QueueMonitor) Run(ctx context.Context) {
	for ctx.Err() == nil {
		q.sample(ctx)
		timer := time.NewTimer(q.interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (q *QueueMonitor) sample(ctx context.Context) {
	queryCtx, cancel := context.WithTimeout(ctx, q.timeout)
	defer cancel()
	started := time.Now()
	snapshot, err := q.source.QueueSnapshot(queryCtx)
	next := *q.state.Load()
	next.duration = time.Since(started).Seconds()
	if err == nil {
		next.snapshot = snapshot
		next.success = 1
		next.lastSuccess = float64(time.Now().UnixNano()) / 1e9
	} else {
		next.success = 0
		if ctx.Err() == nil {
			q.logger.Warn("queue metrics sampling failed", logsafe.Error(err))
		}
	}
	q.state.Store(&next)
}
