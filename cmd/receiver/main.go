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
	"github.com/pbsav/webhook-delivery-service/internal/receiver"
)

func main() {
	if err := run(); err != nil {
		slog.Error("receiver failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	cfg, err := receiver.LoadConfig()
	if err != nil {
		return err
	}
	handler, err := receiver.NewHandler(cfg, logger)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen receiver: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 65 * time.Second, IdleTimeout: 60 * time.Second, ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelError)}
	logger.Info("test receiver started", "addr", listener.Addr().String())
	return app.Serve(ctx, server, listener, 10*time.Second)
}
