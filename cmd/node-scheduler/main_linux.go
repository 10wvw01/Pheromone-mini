//go:build linux

package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
)

func main() {
	path := flag.String("config", "configs/node.example.json", "node deployment configuration")
	flag.Parse()
	c, err := nodeconfig.Load(*path)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := node.RunControl(ctx, c); err != nil {
		log.Fatal(err)
	}
}
