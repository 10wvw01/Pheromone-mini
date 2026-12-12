package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"triggerEngine/internal/logging"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/queue"
)

// main 解析 Queue 选项并运行队列进程。
func main() {
	defer func() {
		if err := perftrace.Flush(); err != nil {
			slog.Error("export performance trace", "error", err)
		}
	}()
	configPath := flag.String("config", "", "Queue Process deployment YAML")
	trace := flag.Bool("trace", false, "Emit structured debug diagnostics")
	flag.Parse()
	if err := logging.Configure(*trace); err != nil {
		log.Fatal(err)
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
