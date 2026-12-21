package main

import (
	"net/http"
	h "triggerEngine/internal/communication/http"
	"triggerEngine/internal/mock/eventbus"
	"triggerEngine/internal/platform/logging"
)

func main() {
	logging.Configure()
	m := http.NewServeMux()
	h.BusAPI(m, &eventbus.Bus{Capacity: 256})
	h.Serve("8083", m, nil, nil)
}
