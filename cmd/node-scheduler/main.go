package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"triggerEngine/internal/node"
	"triggerEngine/internal/platform/config"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	n, e := node.New(config.Read())
	if e != nil {
		log.Fatal(e)
	}
	if e = n.Run(ctx); e != nil {
		log.Fatal(e)
	}
}
