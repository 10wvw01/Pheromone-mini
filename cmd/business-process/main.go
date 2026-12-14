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
	"triggerEngine/internal/logging"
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

// TryEnqueue 非阻塞提交任务到本地执行通道。
// 参数：task 为待处理的任务调用。
// 返回：任务池返回的受理状态。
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

// main 将业务进程执行结果转换为退出码。
func main() { os.Exit(mainExit()) }

// mainExit 解析业务进程选项并运行相应模式。
// 返回：供操作系统使用的进程退出码。
func mainExit() int {
	defer func() {
		if err := perftrace.Flush(); err != nil {
			slog.Error("export performance trace", "error", err)
		}
	}()
	capacity := flag.Int("pool-capacity", 16, "Task Pool capacity; zero always returns NoCapacity")
	inproc := flag.String("inproc-a", "", "Run one in-process Task A round with this session prefix")
	chain := flag.Bool("chain", false, "Run the synchronized E2E chain fixture")
	shmFD := flag.Int("shm-fd", -1, "Inherited business data SHM descriptor")
	shmInit := flag.Bool("shm-init", false, "Initialize the inherited business data SHM descriptor")
	flag.Parse()
	if err := logging.Configure(false); err != nil {
		log.Print(err)
		return 1
	}
	if *inproc != "" && (*chain || *capacity != 16 || !*shmInit || !perftrace.Detailed()) {
		log.Print("inproc-a requires detail trace, --shm-init, capacity 16 and no --chain")
		return 1
	}
	if *capacity < 0 || (*chain && *capacity == 0) {
		log.Print("invalid Task Pool capacity")
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *capacity, *chain, *shmFD, *shmInit, *inproc); err != nil {
		log.Print(err)
		return 1
	}
	return 0
}

// run 初始化运行时和共享数据池并选择任务消费模式。
// 参数：ctx 为控制等待、取消和截止时间的上下文；capacity 为允许容纳的最大条目数；chain 为是否成功、命中或满足该函数所述条件；shmFD 为共享数据池使用的文件描述符；shmInit 为是否初始化文件描述符指向的共享区。
// 返回：操作失败原因，成功时为 nil。
func run(ctx context.Context, capacity int, chain bool, shmFD int, shmInit bool, inproc string) error {
	cfg, err := config.LoadNodeSchedulerConfig(os.Getenv("PHEROMONE_NODE_CONFIG"))
	if err != nil {
		return err
	}
	dataConfig := batchDataConfig
	if chain || inproc != "" {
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
	logger := slog.Default()
	logger.Info("Business SHM mapped", "device", fdStat.Dev, "inode", fdStat.Ino,
		"initialized", shmInit, "config", dataPool.Config(), "fd_closed", true)
	if inproc != "" {
		return runInprocA(ctx, dataPool, cfg.AppConfigPaths, inproc)
	}
	deps := engine.Dependencies{Logger: logger, AppConfigPaths: cfg.AppConfigPaths, NodeConfig: &cfg}
	var fixture *chainFixture
	var pool taskPool
	if chain {
		probe := resource.NewLinux(timing.System{}, nil)
		fixture = newChainFixture(dataPool, logger, probe, capacity)
		deps.Pool, deps.Logger, deps.Probe = fixture.pool, logger, probe
		fixture.unblocked = os.Getenv("PHEROMONE_CHAIN_UNBLOCKED") == "1"
		fixture.deferWorkerLogs = os.Getenv("PHEROMONE_CHAIN_DEFER_WORKER_LOGS") == "1"
		if fixture.deferWorkerLogs && (!fixture.unblocked || !perftrace.Enabled()) {
			return fmt.Errorf("deferred worker logs require unblocked chain and PerfTrace")
		}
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

// execute 逐个读取调用的输入并执行任务。
// 参数：ctx 为控制等待、取消和截止时间的上下文；sdk 为指向 shm.DataSdk 的引用；tasks 为接收通道 <-chan contract.TaskInvocation；logger 为写入诊断信息的日志器。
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

// readBatch 按对象令牌从共享数据池读取并解码整数批次。
// 参数：sdk 为指向 shm.DataSdk 的引用；token 为调用方保存的不透明对象令牌。
// 返回：解码后的批次及读取或解码错误。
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

// stdinLines 按行转发标准输入并响应取消。
// 参数：ctx 为控制等待、取消和截止时间的上下文；logger 为写入诊断信息的日志器。
// 返回：标准输入的逐行通道；读取结束后关闭。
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

// readSubmissions 消费标准输入中的提交指令。
// 参数：ctx 为控制等待、取消和截止时间的上下文；pool 为指向 shm.ShmPool 的引用；logger 为写入诊断信息的日志器。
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

// submit 把输入批次提交到共享池并按提交选项发送通知。
// 参数：pool 为指向 shm.ShmPool 的引用；key 为用于匹配或索引数据的键；input 为submission 值。
// 返回：已提交对象的令牌及提交或通知错误。
func submit(pool *shm.ShmPool, key uint64, input submission) (string, error) {
	if len(input.Values) == 0 || len(input.Values) > int(pool.Config().SlotSize)/8 {
		return "", fmt.Errorf("batch must contain 1–%d values", pool.Config().SlotSize/8)
	}
	payload := make([]byte, 8*len(input.Values))
	for i, value := range input.Values {
		binary.LittleEndian.PutUint64(payload[8*i:], uint64(value))
	}
	ref, err := shm.NewDataSdk(pool).Put(key, payload, shm.PutOptions{
		AppName: input.App, Bucket: input.Bucket, Key: input.Key, SessionID: input.SessionID,
		StoreOnly: input.StoreOnly,
	})
	if ref == (shm.ObjRef{}) {
		return "", err
	}
	return ref.String(), err
}
