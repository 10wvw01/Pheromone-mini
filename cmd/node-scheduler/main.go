package main

import (
	"context"
	"log"
	"net/http"
	"triggerEngine/internal/adapter/managementapi"
	h "triggerEngine/internal/communication/http"
	"triggerEngine/internal/node/artifact"
	"triggerEngine/internal/node/eventconsumer"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/node/registry"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/node/trigger"
	"triggerEngine/internal/platform/logging"
	"triggerEngine/internal/platform/objectstore"
	"triggerEngine/internal/resource"
	c "triggerEngine/pkg/contract"
)

func main() {
	logging.Configure()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store, e := objectstore.New(ctx, true)
	if e != nil {
		log.Fatal(e)
	}
	a := artifact.New(store)
	index := new(trigger.Index)
	events := make(chan c.Event, 256)
	bus := h.Bus{URL: h.Env("BUS", "http://127.0.0.1:8083"), Ctx: ctx, Events: events}
	g := registry.New(store, a, index, bus)
	l := noderesource.New(resource.Standard())
	d := new(h.Dispatcher)
	s := &scheduler.Scheduler{L: l, D: d, S: scoring.Default{}}
	m := http.NewServeMux()
	d.API(m, l)
	managementapi.API(m, a, g, l, h.Env("ADMIN_TOKEN", ""))
	if e = g.Restore(ctx); e != nil {
		log.Fatal(e)
	}
	h.Serve("8080", m, nil, func(ctx context.Context) { go s.Reconcile(ctx); eventconsumer.Run(ctx, events, index, s) })
}
