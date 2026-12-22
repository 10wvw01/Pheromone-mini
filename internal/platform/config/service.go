package config

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"time"
)

var Commit = "dev"

func Env(k, d string) string {
	v, ok := os.LookupEnv(k)
	if !ok {
		return d
	}
	if v == "" {
		log.Fatal(k)
	}
	return v
}
func Number(k string, d, max int) int {
	v, e := strconv.Atoi(Env(k, strconv.Itoa(d)))
	if e != nil || v < 1 || v > max {
		log.Fatal(k)
	}
	return v
}
func Duration(k string, d time.Duration) time.Duration {
	v, e := time.ParseDuration(Env(k, d.String()))
	if e != nil || v < time.Millisecond || v > 24*time.Hour {
		log.Fatal(k)
	}
	return v
}

type Service struct {
	Limits
	App, SO, Dir, Pool, Node, Runtime, ID                                            string
	Control, Frame, Object, Capacity, Workers, Tasks, Messages, Retries, Connections int
	RPC, Event, Message, TTL, Reap, SDK, Dedup                                       time.Duration
}

func Read() Service {
	l, e := Load()
	if e != nil {
		log.Fatal(e)
	}
	dir := Env("IPC_DIR", "/run/pheromone/ipc")
	id := Env("RUNTIME_ID", "runtime-001")
	s := Service{Limits: l, App: Env("APP_CONFIG_PATH", "/opt/pheromone/config/app.json"), SO: Env("SO_DIR", "/opt/pheromone/so"), Dir: dir, ID: id,
		Pool: Env("DATAPOOL_SOCKET", dir+"/datapool.sock"), Node: Env("NODE_SOCKET", dir+"/node.sock"), Runtime: Env("RUNTIME_SOCKET_PATH", dir+"/runtime/"+id+".sock"),
		Control: Number("MAX_CONTROL_FRAME", 1<<20, 64<<20), Frame: Number("MAX_FRAME_SIZE", 24<<20, 128<<20), Object: Number("MAX_OBJECT_SIZE", 16<<20, 64<<20), Capacity: Number("DATA_POOL_CAPACITY", 512<<20, 1<<40),
		Workers: Number("WORKERS", 2, 256), Tasks: Number("TASK_STAGING_CAPACITY", 128, 65536), Messages: Number("MESSAGE_STAGING_CAPACITY", 128, 65536), Retries: Number("MESSAGE_RETRY_LIMIT", 3, 100), Connections: Number("MAX_CONNECTIONS", 64, 1024),
		RPC: Duration("RPC_TIMEOUT", 3*time.Second), Event: Duration("EVENT_ACK_TIMEOUT", 500*time.Millisecond), Message: Duration("MESSAGE_DISPATCH_TIMEOUT", time.Second), TTL: Duration("OBJECT_RETENTION_TTL", 5*time.Minute), Reap: Duration("OBJECT_REAPER_INTERVAL", time.Second), SDK: Duration("SDK_OPERATION_TIMEOUT", 3*time.Second), Dedup: Duration("MESSAGE_DEDUP_TTL", 10*time.Minute)}
	if s.Control > s.Frame || s.Frame < 4*((s.Object+2)/3)+1024 || s.Capacity < 72 || s.Connections < 3 || s.Event >= s.SDK || filepath.Base(id) != id {
		log.Fatal("invalid limits")
	}
	for _, p := range []string{s.Pool, s.Node, s.Runtime} {
		if !filepath.IsAbs(p) || len(p) >= 108 {
			log.Fatal("invalid socket path")
		}
	}
	log.Printf("v1.5.0 commit=%s %s %s/%s %+v", Commit, runtime.Version(), runtime.GOOS, runtime.GOARCH, s)
	return s
}
func Health(ctx context.Context, ready func() bool) {
	go func() {
		for ctx.Err() == nil {
			os.WriteFile("/tmp/live", nil, 0600)
			if ready() {
				os.WriteFile("/tmp/ready", nil, 0600)
			} else {
				os.Remove("/tmp/ready")
			}
			time.Sleep(100 * time.Millisecond)
		}
		os.Remove("/tmp/ready")
	}()
}
