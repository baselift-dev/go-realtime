package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/supabase-community/go-realtime/internal/config"
	"github.com/supabase-community/go-realtime/internal/observability"
	"github.com/supabase-community/go-realtime/internal/server"
	"github.com/supabase-community/go-realtime/internal/store"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	shutdownLogging, err := observability.SetupLogging(observability.LoggingConfig{
		Level: cfg.LogLevel, Engine: cfg.LogsEngine,
		LogflareURL: cfg.LogflareLoggerBackendURL, LogflareAPIKey: cfg.LogflareAPIKey, LogflareSourceID: cfg.LogflareSourceID,
	})
	if err != nil {
		slog.Error("logging initialization failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer shutdownCancel()
		if err := shutdownLogging(shutdownCtx); err != nil {
			fmt.Fprintf(os.Stderr, "logging shutdown failed: %v\n", err)
		}
	}()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	shutdownTracing, err := observability.SetupTracing(ctx)
	if err != nil {
		slog.Error("OpenTelemetry initialization failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer shutdownCancel()
		if err := shutdownTracing(shutdownCtx); err != nil {
			slog.Warn("OpenTelemetry shutdown failed", "error", err)
		}
	}()
	st, err := store.NewPostgresWithReplica(ctx, cfg.DatabaseURL, cfg.DatabaseReplicaURL, cfg.DBSchema, cfg.DBEncryptionKey, cfg.DBAfterConnectQuery, cfg.DBIPVersion, cfg.DBPoolSize, cfg.DBReplicaPoolSize)
	if err != nil {
		slog.Error("control database connection failed", "error", err)
		os.Exit(1)
	}
	app, err := server.New(cfg, st)
	if err != nil {
		st.Close()
		slog.Error("server initialization failed", "error", err)
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		app.Close()
		slog.Error("HTTP listener failed", "error", err)
		os.Exit(1)
	}
	httpServer := &http.Server{Addr: cfg.Address, Handler: app.Handler(), ReadHeaderTimeout: 10_000_000_000, MaxHeaderBytes: cfg.MaxHeaderBytes}
	go func() {
		slog.Info("go realtime listening", "address", cfg.Address)
		if err := httpServer.Serve(newLimitListener(listener, cfg.MaxConnections)); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server failed", "error", err)
			cancel()
		}
	}()
	<-ctx.Done()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)
	app.Close()
}
