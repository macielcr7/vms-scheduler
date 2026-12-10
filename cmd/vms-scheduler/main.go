package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/macielcr7/vms-scheduler/internal/app"
	"github.com/macielcr7/vms-scheduler/internal/config"
	logshared "github.com/macielcr7/vms-scheduler/internal/infra/log/shared"
	otelsetup "github.com/macielcr7/vms-scheduler/internal/infra/observability/otel"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("config load failed", "err", err)
		panic(err)
	}
	slog.SetDefault(logshared.New(cfg.LogLevel))

	shutdownOTEL, err := otelsetup.Setup(context.Background(), "vms-scheduler")
	if err != nil {
		slog.Error("otel setup failed", "err", err)
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownOTEL(shutdownCtx); err != nil {
			slog.Error("otel shutdown failed", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := app.Run(ctx, cfg); err != nil {
		slog.Error("run failed", "err", err)
		panic(err)
	}
}
