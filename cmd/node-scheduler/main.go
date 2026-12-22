package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"triggerEngine/internal/adapter/managementapi"
	h "triggerEngine/internal/communication/http"
	"triggerEngine/internal/node/artifact"
	"triggerEngine/internal/node/eventconsumer"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/node/registry"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/node/trigger"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/logging"
	"triggerEngine/internal/platform/objectstore"
	"triggerEngine/internal/resource"
)

func main() {
	logging.Configure()
	limits, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Fprintf(os.Stderr, "limits %+v\n", limits)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store, e := objectstore.New(ctx, true)
	if e != nil {
		log.Fatal(e)
	}
	a := artifact.New(store)
	index := new(trigger.Index)
	consumer := &eventconsumer.Consumer{Limits: limits}
	bus := h.Bus{URL: h.Env("BUS", "http://127.0.0.1:8083")}
	g := registry.New(store, a, index)
	l := noderesource.New(resource.Standard())
	d := new(h.Dispatcher)
	s := &scheduler.Scheduler{Limits: limits, L: l, D: d, S: scoring.Default{}}
	m := http.NewServeMux()
	d.API(m, l)
	managementapi.API(m, a, g, l, h.Env("ADMIN_TOKEN", ""))
	if e = g.Restore(ctx); e != nil {
		log.Fatal(e)
	}
	m.HandleFunc("GET /internal/v1/consumer", func(w http.ResponseWriter, r *http.Request) { h.Send(w, 200, consumer.Status(), nil) })
	m.HandleFunc("GET /internal/v1/counts", func(w http.ResponseWriter, r *http.Request) { h.Send(w, 200, consumer.Counts(), nil) })
	h.Serve("8080", m, consumer.Ready.Load, func(ctx context.Context) { go s.Reconcile(ctx); consumer.Run(ctx, bus, index, s) })
}
