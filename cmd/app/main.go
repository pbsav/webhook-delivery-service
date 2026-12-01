package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/app"
	"github.com/pbsav/webhook-delivery-service/internal/config"
	"github.com/pbsav/webhook-delivery-service/internal/handler"
	"github.com/pbsav/webhook-delivery-service/internal/metrics"
	"github.com/pbsav/webhook-delivery-service/internal/postgres"
	repository "github.com/pbsav/webhook-delivery-service/internal/repository/postgres"
	"github.com/pbsav/webhook-delivery-service/internal/service"
	"github.com/pbsav/webhook-delivery-service/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("application failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startupCtx, cancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	pool, err := postgres.Open(startupCtx, cfg.DatabaseURL, cfg.DBMaxConns)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	defer pool.Close()
	repo := repository.NewWebhookRepository(pool)
	webhookService, err := service.NewWebhookService(repo, cfg.AllowedWebhookURLs)
	if err != nil {
		return fmt.Errorf("create webhook service: %w", err)
	}
	sender, err := worker.NewHTTPSender(cfg.AllowedWebhookURLs, cfg.AllowedWebhookCIDRs, cfg.DeliveryTimeout, cfg.SigningSecret)
	if err != nil {
		return fmt.Errorf("create delivery sender: %w", err)
	}
	defer sender.Close()
	observability := metrics.NewHTTP()
	queueMetrics, err := observability.TrackQueue(repo, cfg.MetricsPollInterval, cfg.MetricsDBTimeout, logger)
	if err != nil {
		return fmt.Errorf("create queue monitor: %w", err)
	}
	workers, err := worker.NewPool(repo, sender, worker.Config{
		Count: cfg.WorkerCount, PollInterval: cfg.WorkerPollInterval, ClaimLease: cfg.ClaimLease,
		RequestTimeout: cfg.DeliveryTimeout, DBTimeout: cfg.WorkerDBTimeout,
		RecoveryInterval: cfg.RecoveryInterval, RecoveryBatch: 100,
		Retry: worker.RetryPolicy{Base: cfg.RetryBaseDelay, Max: cfg.RetryMaxDelay},
	}, logger, observability)
	if err != nil {
		return err
	}
	router := handler.NewRouter(func(checkCtx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return pool.Ping(checkCtx)
	}, cfg.DBPingTimeout, handler.Routes{Webhooks: handler.NewWebhookHandler(webhookService, logger), Metrics: observability})
	server := &http.Server{
		Addr: cfg.HTTPAddr, Handler: router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      config.HTTPWriteTimeout,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	logger.Info("application started", "http_addr", listener.Addr().String())
	background := func(ctx context.Context) {
		done := make(chan struct{})
		go func() { defer close(done); queueMetrics.Run(ctx) }()
		workers.Run(ctx)
		<-done
	}
	if err := app.ServeWithBackground(ctx, server, listener, cfg.ShutdownTimeout, background); err != nil {
		return err
	}
	logger.Info("application stopped")
	return nil
}
