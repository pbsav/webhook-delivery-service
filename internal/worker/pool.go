package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/logsafe"
)

type Repository interface {
	ClaimNext(context.Context, time.Duration) (*domain.Webhook, error)
	CompleteAttempt(context.Context, string, string, domain.AttemptResult) (domain.Status, error)
	RecoverExpired(context.Context, int32) (int64, error)
}

type Sender interface {
	Send(context.Context, *domain.Webhook) DeliveryResult
}
type Observer interface {
	Attempt(time.Duration)
	Result(string)
	Recovered(int64)
	Delivered(time.Duration)
}

type Config struct {
	Count            int
	PollInterval     time.Duration
	ClaimLease       time.Duration
	RequestTimeout   time.Duration
	DBTimeout        time.Duration
	RecoveryInterval time.Duration
	RecoveryBatch    int32
	Retry            RetryPolicy
}

type Pool struct {
	repository Repository
	sender     Sender
	config     Config
	logger     *slog.Logger
	observer   Observer
}

func NewPool(repository Repository, sender Sender, cfg Config, logger *slog.Logger, observer Observer) (*Pool, error) {
	if cfg.Count < 1 || cfg.Count > 8 || cfg.PollInterval <= 0 || cfg.RequestTimeout <= 0 || cfg.DBTimeout <= 0 ||
		cfg.ClaimLease <= cfg.RequestTimeout || cfg.ClaimLease-cfg.RequestTimeout <= cfg.DBTimeout ||
		cfg.RecoveryInterval <= 0 || cfg.RecoveryBatch < 1 || cfg.RecoveryBatch > 1000 || cfg.Retry.Base < time.Millisecond || cfg.Retry.Max < cfg.Retry.Base {
		return nil, fmt.Errorf("invalid worker configuration")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Pool{repository: repository, sender: sender, config: cfg, logger: logger, observer: observer}, nil
}

// При остановке новые задания не берём, начатые доставки завершаем до закрытия БД.
func (p *Pool) Run(ctx context.Context) {
	var group sync.WaitGroup
	for i := 0; i < p.config.Count; i++ {
		group.Add(1)
		go func() { defer group.Done(); p.work(ctx) }()
	}
	group.Add(1)
	go func() { defer group.Done(); p.recover(ctx) }()
	group.Wait()
}

func (p *Pool) work(ctx context.Context) {
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, p.config.DBTimeout)
		task, err := p.repository.ClaimNext(claimCtx, p.config.ClaimLease)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !errors.Is(err, domain.ErrNoTask) {
				p.logger.Error("claim webhook failed", logsafe.Error(err))
			}
			if !wait(ctx, p.config.PollInterval) {
				return
			}
			continue
		}
		p.deliver(ctx, task)
	}
}

func (p *Pool) deliver(runCtx context.Context, task *domain.Webhook) {
	if task == nil || task.ClaimToken == nil {
		p.logger.Error("repository returned an invalid delivery claim")
		p.observe("persist_error")
		return
	}
	// После сигнала остановки ещё нужно сохранить результат текущей доставки.
	base := context.WithoutCancel(runCtx)
	sendCtx, cancel := context.WithTimeout(base, p.config.RequestTimeout)
	started := time.Now()
	result := p.sender.Send(sendCtx, task)
	elapsed := time.Since(started)
	cancel()
	if p.observer != nil {
		p.observer.Attempt(elapsed)
	}
	writeCtx, cancel := context.WithTimeout(base, p.config.DBTimeout)
	defer cancel()
	outcome := "failed"
	status, err := p.repository.CompleteAttempt(writeCtx, task.ID, *task.ClaimToken, domain.AttemptResult{
		Delivered: result.Delivered, Retryable: result.Retryable, HTTPStatus: result.HTTPStatus, Duration: elapsed, Reason: result.Reason, NextRetryAt: time.Now().Add(p.config.Retry.Delay(task.Attempts)),
	})
	switch status {
	case domain.StatusDelivered:
		outcome = "delivered"
	case domain.StatusPending:
		outcome = "retry"
	}
	if errors.Is(err, domain.ErrClaimLost) {
		p.observe("claim_lost")
		p.logger.Warn("delivery result rejected; claim lost", "webhook_id", task.ID)
		return
	}
	if err != nil {
		// Результат не сохранился. Ждём recovery: получатель уже мог принять запрос.
		p.observe("persist_error")
		p.logger.Error("persist delivery result failed", "webhook_id", task.ID, logsafe.Error(err))
		return
	}
	p.observe(outcome)
	if outcome == "delivered" && p.observer != nil && !task.CreatedAt.IsZero() {
		age := time.Since(task.CreatedAt)
		if age < 0 {
			age = 0
		}
		p.observer.Delivered(age)
	}
	p.logger.Info("webhook attempt finished", "webhook_id", task.ID, "attempt", task.Attempts, "outcome", outcome)
}

func (p *Pool) recover(ctx context.Context) {
	for ctx.Err() == nil {
		queryCtx, cancel := context.WithTimeout(ctx, p.config.DBTimeout)
		count, err := p.repository.RecoverExpired(queryCtx, p.config.RecoveryBatch)
		cancel()
		if err != nil && ctx.Err() == nil {
			p.logger.Error("recover webhooks failed", logsafe.Error(err))
		}
		if err == nil && count > 0 && p.observer != nil {
			p.observer.Recovered(count)
		}
		if !wait(ctx, p.config.RecoveryInterval) {
			return
		}
	}
}

func (p *Pool) observe(outcome string) {
	if p.observer != nil {
		p.observer.Result(outcome)
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
