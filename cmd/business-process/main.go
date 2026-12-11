package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"triggerEngine/internal/perftrace"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
	"triggerEngine/internal/wiring"
	"triggerEngine/shm"
	"triggerEngine/testsupport/mockdatasdk"
)

type taskPool struct {
	tasks chan contract.TaskInvocation
}

func (p taskPool) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	if cap(p.tasks) == 0 {
		return contract.EnqueueNoCapacity
	}
	select {
	case p.tasks <- task:
		return contract.EnqueueAccepted
	default:
		return contract.EnqueueNoCapacity
	}
}

type submission struct {
	App       string  `json:"app_name"`
	Bucket    string  `json:"bucket"`
	Key       string  `json:"key"`
	SessionID string  `json:"session_id"`
	Values    []int64 `json:"values"`
}

func main() {
	defer func() {
		if err := perftrace.Flush(); err != nil {
			slog.Error("export performance trace", "error", err)
		}
	}()
	dataDir := flag.String("data-dir", "", "Shared mock Data SDK directory")
	capacity := flag.Int("pool-capacity", 16, "Mock Task Pool capacity; zero always returns NoCapacity")
	chain := flag.Bool("chain", false, "Run the synchronized E2E chain fixture")
	shmFD := flag.Int("shm-fd", -1, "Inherited business data SHM descriptor (chain mode)")
	shmInit := flag.Bool("shm-init", false, "Initialize the inherited business data SHM descriptor")
	flag.Parse()
	if *capacity < 0 || (*chain && *capacity == 0) {
		log.Fatal("invalid mock Task Pool capacity")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *dataDir, *capacity, *chain, *shmFD, *shmInit); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, dataDir string, capacity int, chain bool, shmFD int, shmInit bool) error {
	cfg, err := config.LoadNodeSchedulerConfig(os.Getenv("PHEROMONE_NODE_CONFIG"))
	if err != nil {
		return err
	}
	var store *mockdatasdk.Store
	var dataPool *shm.ShmPool
	if chain {
		if shmFD < 0 {
			return fmt.Errorf("chain mode requires --shm-fd")
		}
		dataPool, err = shm.OpenShmPoolFD(chainDataConfig, shmFD, shmInit)
		if err != nil {
			return err
		}
		defer dataPool.Close()
	} else {
		store, err = mockdatasdk.Open(dataDir)
		if err != nil {
			return err
		}
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("pid", os.Getpid())
	deps := engine.Dependencies{Logger: logger, AppConfigPaths: cfg.AppConfigPaths, NodeConfig: &cfg}
	var fixture *chainFixture
	var pool taskPool
	if chain {
		logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug})).With("pid", os.Getpid())
		probe := resource.NewLinux(timing.System{}, nil)
		fixture = newChainFixture(dataPool, logger, probe, capacity)
		deps.Pool, deps.Logger, deps.Probe = fixture.pool, logger, probe
	} else {
		pool = taskPool{tasks: make(chan contract.TaskInvocation, capacity)}
		deps.Pool = pool
	}
	runtime := engine.New(deps)
	defer runtime.Close()
	if err := wiring.Install(runtime); err != nil {
		return err
	}
	for _, app := range cfg.AppConfigPaths {
		if err := api.TriggerInit(app); err != nil {
			return err
		}
	}
	if fixture != nil {
		fixture.pending = runtime.SourcePendingCount
		return fixture.run(ctx)
	}
	go execute(ctx, store, pool.tasks, logger)
	go readSubmissions(store, logger)
	<-ctx.Done()
	return nil
}

func execute(ctx context.Context, store *mockdatasdk.Store, tasks <-chan contract.TaskInvocation, logger *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case task := <-tasks:
			values, err := store.Read(task.DataAddr)
			if err != nil {
				logger.Error("business data read failed", "task_id", task.TaskID, "data_addr", task.DataAddr, "error", err)
				continue
			}
			var sum int64
			for _, value := range values {
				sum += value
			}
			completed, _ := ipc.MonotonicRawNowNS()
			logger.Info("business task executed", "completed_monotonic_raw_ns", completed, "task_id", task.TaskID, "app_name", task.AppName, "so_name", task.SOName,
				"func_name", task.FuncName, "session_id", task.SessionID, "data_addr", task.DataAddr, "values", values, "sum", sum)
		}
	}
}

func readSubmissions(store *mockdatasdk.Store, logger *slog.Logger) {
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		var input submission
		if err := json.Unmarshal(lines.Bytes(), &input); err != nil {
			logger.Error("decode business input", "error", err)
			continue
		}
		if token, err := submit(store, input); err != nil {
			logger.Error("business input failed", "session_id", input.SessionID, "data_addr", token, "error", err)
		} else {
			logger.Info("business input accepted", "session_id", input.SessionID, "data_addr", token)
		}
	}
	if err := lines.Err(); err != nil {
		logger.Error("read business input", "error", err)
	}
}

func submit(store *mockdatasdk.Store, input submission) (string, error) {
	if len(input.Values) == 0 {
		return "", fmt.Errorf("batch must contain at least one value")
	}
	token, err := store.Commit(input.Values)
	if err != nil {
		return "", err
	}
	event := api.DataReadyEvent{AppName: input.App, Bucket: input.Bucket, Key: input.Key, SessionID: input.SessionID, DataAddr: token}
	return token, api.EventTriggerNotify(event, api.FunctionIdentity{})
}
