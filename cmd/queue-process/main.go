package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"triggerEngine/internal/queue"
)

func main() {
	configPath := flag.String("config", "", "Queue Process deployment YAML")
	trace := flag.Bool("trace", false, "Emit structured debug diagnostics")
	flag.Parse()
	if *trace {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug})).With("pid", os.Getpid()))
	}
	if *configPath == "" {
		log.Fatal("--config is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := queue.Run(ctx, *configPath); err != nil {
		log.Fatal(err)
	}
}
