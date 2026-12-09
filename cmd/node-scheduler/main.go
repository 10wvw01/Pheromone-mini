package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"triggerEngine/internal/node"
)

func main() {
	manifest := flag.String("config", "", "Node Scheduler deployment YAML")
	flag.Parse()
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
