package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"triggerEngine/examples/v150/business"
	"triggerEngine/internal/platform/config"
	rt "triggerEngine/internal/runtime"
	api "triggerEngine/pkg/taskapi"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	r := &rt.Runtime{S: config.Read()}
	actor := business.NewActor()
	r.Adapter.After = actor.Completed
	r.Adapter.Handler = func(pid string) api.Actor { return actor.Bind(r.SDK(ctx, pid)) }
	if e := r.Run(ctx, func(ctx context.Context, r *rt.Runtime) {
		actor.Run(ctx, func() *api.DataSDK {
			if !r.Manager.Ready() {
				return nil
			}
			return r.SDK(ctx, r.Manager.Identity().ProcessID)
		})
	}); e != nil {
		log.Fatal(e)
	}
}
