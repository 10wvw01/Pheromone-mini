package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"triggerEngine/internal/app"
	"triggerEngine/internal/datapool"
	"triggerEngine/internal/platform/config"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	s := config.Read()
	a, e := app.Load(s.App)
	if e != nil {
		log.Fatal(e)
	}
	r, e := datapool.Open(s.Capacity, s.TTL)
	if e != nil {
		log.Fatal(e)
	}
	defer r.Close()
	dp := datapool.Server{Arena: r, Settings: s, App: a}
	if e = dp.Run(ctx); e != nil {
		log.Fatal(e)
	}
	config.Health(ctx, func() bool { return true })
	<-ctx.Done()
}
