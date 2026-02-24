package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"hlsorchestrator/internal/config"
	"hlsorchestrator/internal/metrics"
	"hlsorchestrator/internal/server"
	"hlsorchestrator/internal/store"
)

func main() {
	configPath := flag.String("config", "cmd/build/config/config.json", "path to JSON config file")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadFromFile(*configPath)
	if err != nil {
		log.Error("failed to load config", "path", *configPath, "err", err)
		os.Exit(1)
	}

	st := store.NewInMemory(cfg.WindowSize)
	m := &metrics.Counters{}

	srv := server.New(server.Dependencies{
		Log:     log,
		Store:   st,
		Metrics: m,
		Config:  server.Config{Addr: cfg.Addr},
	})

	go func() {
		log.Info("server listening", "addr", cfg.Addr, "window_size", cfg.WindowSize)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	log.Info("shutting down")
	_ = srv.Shutdown(ctx)
	log.Info("shutdown complete")
}
