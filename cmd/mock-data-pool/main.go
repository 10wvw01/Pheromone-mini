package main

import (
	"encoding/json"
	"log"
	"net/http"
	"triggerEngine/internal/adapter/datapool"
	h "triggerEngine/internal/communication/http"
	p "triggerEngine/internal/mock/datapool"
	"triggerEngine/internal/platform/logging"
)

func main() {
	logging.Configure()
	m := http.NewServeMux()
	pool := &p.Pool{Bus: h.Bus{URL: h.Env("BUS", "http://127.0.0.1:8083")}}
	if e := json.Unmarshal([]byte(h.Env("RULES", "{}")), &pool.Rules); e != nil {
		log.Fatal(e)
	}
	datapool.API(m, pool)
	h.Serve("8082", m, nil, nil)
}
