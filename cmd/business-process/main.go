package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/perftrace"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
	"triggerEngine/internal/wiring"
	"triggerEngine/shm"
)

// The general E2E fixture retains batches until deployment teardown because
// several tasks and replayed deliveries can reference the same submission.
var batchDataConfig = shm.PoolConfig{SlotSize: 1024, SlotCount: 16384, BucketCount: 8, RingCap: 16384}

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
	StoreOnly bool    `json:"store_only,omitempty"`
}

func main() { os.Exit(mainExit()) }

func mainExit() int {
	defer func() {
		if err := perftrace.Flush(); err != nil {
			slog.Error("export performance trace", "error", err)
		}
	}()
	capacity := flag.Int("pool-capacity", 16, "Task Pool capacity; zero always returns NoCapacity")
	chain := flag.Bool("chain", false, "Run the synchronized E2E chain fixture")
	shmFD := flag.Int("shm-fd", -1, "Inherited business data SHM descriptor")
	shmInit := flag.Bool("shm-init", false, "Initialize the inherited business data SHM descriptor")
	flag.Parse()
	if *capacity < 0 || (*chain && *capacity == 0) {
		log.Print("invalid Task Pool capacity")
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *capacity, *chain, *shmFD, *shmInit); err != nil {
		log.Print(err)
		return 1
	}
	return 0
}

func run(ctx context.Context, capacity int, chain bool, shmFD int, shmInit bool) error {
	cfg, err := config.LoadNodeSchedulerConfig(os.Getenv("PHEROMONE_NODE_CONFIG"))
	if err != nil {
		return err
	}
	dataConfig := batchDataConfig
	if chain {
		dataConfig = chainDataConfig
	}
	if shmFD < 0 {
		return fmt.Errorf("business process requires --shm-fd")
	}
	var fdStat syscall.Stat_t
	if err := syscall.Fstat(shmFD, &fdStat); err != nil {
		return err
	}
	dataPool, err := shm.OpenShmPoolFD(dataConfig, shmFD, shmInit)
	closeErr := syscall.Close(shmFD)
	if err != nil {
		return err
	}
	defer dataPool.Close()
	if closeErr != nil {
		return closeErr
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("pid", os.Getpid())
	logger.Info("Business SHM mapped", "device", fdStat.Dev, "inode", fdStat.Ino,
		"initialized", shmInit, "config", dataPool.Config(), "fd_closed", true)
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
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		execute(ctx, shm.NewDataSdk(dataPool), pool.tasks, logger)
	}()
	go func() {
		defer workers.Done()
		readSubmissions(ctx, dataPool, logger)
	}()
	workers.Wait()
	return nil
}

func execute(ctx context.Context, sdk *shm.DataSdk, tasks <-chan contract.TaskInvocation, logger *slog.Logger) {
	for {
		select {
		case <-ctx.Done():
			return
		case task := <-tasks:
			values, err := readBatch(sdk, task.DataAddr)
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

func readBatch(sdk *shm.DataSdk, token string) ([]int64, error) {
	ref, err := shm.ParseObjRef(token)
	if err != nil {
		return nil, err
	}
	if err := sdk.Pin(&ref); err != nil {
		return nil, err
	}
	defer sdk.Unpin(&ref)
	payload, err := sdk.Get(&ref)
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 || len(payload)%8 != 0 {
		return nil, fmt.Errorf("invalid int64 batch length %d", len(payload))
	}
	values := make([]int64, len(payload)/8)
	for i := range values {
		values[i] = int64(binary.LittleEndian.Uint64(payload[8*i:]))
	}
	return values, nil
}

func stdinLines(ctx context.Context, logger *slog.Logger) <-chan string {
	lines := make(chan string)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			select {
			case <-ctx.Done():
				return
			case lines <- scanner.Text():
			}
		}
		if err := scanner.Err(); err != nil {
			logger.Error("read business input", "error", err)
		}
	}()
	return lines
}

func readSubmissions(ctx context.Context, pool *shm.ShmPool, logger *slog.Logger) {
	lines := stdinLines(ctx, logger)
	var sequence uint32
	for {
		var line string
		select {
		case <-ctx.Done():
			return
		case text, ok := <-lines:
			if !ok {
				return
			}
			line = text
		}
		var input submission
		if err := json.Unmarshal([]byte(line), &input); err != nil {
			logger.Error("decode business input", "error", err)
			continue
		}
		sequence++
		key := uint64(os.Getpid())<<32 | uint64(sequence)
		if token, err := submit(pool, key, input); err != nil {
			logger.Error("business input failed", "session_id", input.SessionID, "data_addr", token, "error", err)
		} else {
			logger.Info("business input accepted", "session_id", input.SessionID, "data_addr", token)
		}
	}
}

func submit(pool *shm.ShmPool, key uint64, input submission) (string, error) {
	if len(input.Values) == 0 || len(input.Values) > int(pool.Config().SlotSize)/8 {
		return "", fmt.Errorf("batch must contain 1–%d values", pool.Config().SlotSize/8)
	}
	payload := make([]byte, 8*len(input.Values))
	for i, value := range input.Values {
		binary.LittleEndian.PutUint64(payload[8*i:], uint64(value))
	}
	var token string
	var notifyErr error
	sdk := shm.NewDataSdkWithHook(pool, shm.WriteHookFunc(func(ref *shm.ObjRef, _ *shm.DataSdk) {
		token = ref.String()
		if !input.StoreOnly {
			event := api.DataReadyEvent{AppName: input.App, Bucket: input.Bucket, Key: input.Key,
				SessionID: input.SessionID, DataAddr: token}
			notifyErr = api.EventTriggerNotify(event, api.FunctionIdentity{})
		}
	}))
	_, err := sdk.Put(key, payload)
	if err != nil {
		return "", err
	}
	return token, notifyErr
}
