package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"triggerEngine/internal/adapter/datapool"
	h "triggerEngine/internal/communication/http"
	"triggerEngine/internal/mock/sdk"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/logging"
	"triggerEngine/internal/platform/objectstore"
	"triggerEngine/internal/platform/pluginloader"
	"triggerEngine/internal/platform/resourceprobe"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/runtime/controlpool"
	"triggerEngine/internal/runtime/manager"
	"triggerEngine/internal/runtime/taskqueue"
	"triggerEngine/internal/runtime/workerpool"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

func main() {
	logging.Configure()
	limits, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Fprintf(os.Stderr, "limits %+v\n", limits)
	store, e := objectstore.New(context.Background(), false)
	if e != nil {
		log.Fatal(e)
	}
	client := h.Node{URL: h.Env("NODE", "http://127.0.0.1:8080"), Endpoint: h.Env("ENDPOINT", "http://127.0.0.1:18081"), Updates: make(chan c.DispatchResult, 256)}
	r := &manager.Runtime{Q: make(taskqueue.Queue, limits.QueueCapacity), Workers: 2, Capacity: limits.QueueCapacity, Policy: resource.Standard(), Probe: &resourceprobe.Linux{}, Client: client, Updates: client.Updates}
	factory := func(id string) taskapi.DataSDK {
		return sdk.Session{ID: id, Client: datapool.Client(h.Env("POOL", "http://127.0.0.1:8082"))}
	}
	control := controlpool.Pool{Queue: make(chan c.Message, 64), SDK: factory}
	worker := workerpool.Worker{Runtime: r, SDK: factory, Loader: &pluginloader.Loader{Dir: h.Env("CACHE", "cache"), Store: store}}
	m := http.NewServeMux()
	h.RuntimeAPI(m, r, control.Queue)
	h.Serve("18081", m, r.Ready, func(ctx context.Context) {
		go control.Run(ctx)
		workers, stop := context.WithCancel(context.WithoutCancel(ctx))
		defer stop()
		go client.Run(workers)
		for i := 1; i <= r.Workers; i++ {
			go worker.Run(workers, i)
		}
		r.Run(ctx)
	})
}
