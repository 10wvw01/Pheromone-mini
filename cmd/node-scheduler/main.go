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

	"triggerEngine/internal/node"
)

// main 解析 Node 选项并运行调度进程。
func main() {
	defer func() {
		if err := perftrace.Flush(); err != nil {
			slog.Error("export performance trace", "error", err)
		}
	}()
	manifest := flag.String("config", "", "Node Scheduler deployment YAML")
	trace := flag.Bool("trace", false, "Emit structured debug diagnostics")
	flag.Parse()
	if err := logging.Configure(*trace); err != nil {
		log.Fatal(err)
	}
	if *manifest == "" {
		*manifest = os.Getenv("PHEROMONE_NODE_CONFIG")
	}
	if *manifest == "" {
		log.Fatal("--config or PHEROMONE_NODE_CONFIG is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := node.Run(ctx, *manifest); err != nil {
		log.Fatal(err)
	}
}
