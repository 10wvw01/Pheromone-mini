// Package engine 管理应用配置的注册与任务调度。
package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
)

// stage 记录 V0.6 §13.1 的注册和运行状态，另含 §14.6 所需的关闭状态。
type stage uint8

const (
	uninitialized stage = iota
	initializing
	ready
	running
	closed
)

// Runtime 持有进程的应用索引与调度器。应用注册结束后索引只读，见 V0.6 §13.1–13.3。
type Runtime struct {
	mu       sync.Mutex
	stage    stage
	active   sync.WaitGroup
	samplers sync.WaitGroup
	apps     map[string]*config.App
	delay    config.Delay

	localEpochID string
	taskSequence atomic.Uint64
	taskIDErr    error

	readConfig   func(string) ([]byte, error)
	router       *router
	configGate   *appConfigGate
	local        *localScheduler
	localStarted bool
}

// Dependencies 支持内部配置与测试替换。Pool 省略时使用进程级下游。
type Dependencies struct {
	Pool       contract.TaskPool
	Probe      resource.Probe
	Clock      timing.Clock
	Logger     *slog.Logger
	DelayLimit int
	// ReadConfig 可由集成方提供，用于读取指定路径的配置。
	ReadConfig func(string) ([]byte, error)
	// AppConfigPaths lists the deployment manifest's required app.json files.
	// Nil is reserved for the existing standalone V0.6 test path.
	AppConfigPaths []string
	// ConfigError prevents initialization if an explicitly selected deployment manifest is invalid.
	ConfigError error
	NodeConfig  *config.NodeSchedulerConfig
}

// New 按 V0.6 §4.3 组装运行时，建立应用索引和进程级调度器。
func New(d Dependencies) *Runtime {
	// 为省略的依赖使用默认实现。
	if d.Pool == nil {
		d.Pool = downstreamPool{}
	}
	if d.Clock == nil {
		d.Clock = timing.System{}
	}
	if d.Probe == nil {
		d.Probe = resource.NewSystem(d.Clock)
	}
	if d.Logger == nil {
		d.Logger = slog.Default()
	}
	if d.DelayLimit <= 0 {
		d.DelayLimit = 4096
	}
	if d.ReadConfig == nil {
		d.ReadConfig = readConfig
	}
	var epoch [16]byte
	_, epochErr := rand.Read(epoch[:])
	epochID := ""
	if epochErr == nil {
		epoch[6] = (epoch[6] & 0x0f) | 0x40
		epoch[8] = (epoch[8] & 0x3f) | 0x80
		encoded := hex.EncodeToString(epoch[:])
		epochID = encoded[:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:]
	}
	gate := newAppConfigGate(d.AppConfigPaths)
	if d.ConfigError != nil {
		gate.err = d.ConfigError
	}
	runtime := &Runtime{
		apps: make(map[string]*config.App), readConfig: d.ReadConfig,
		router: newRouter(d), localEpochID: epochID, taskIDErr: epochErr,
		configGate: gate,
	}
	if d.NodeConfig != nil && d.ConfigError == nil {
		local, err := newLocalScheduler(*d.NodeConfig, runtime, d.Logger)
		if err != nil {
			gate.err = err
		} else {
			runtime.local = local
		}
	}
	return runtime
}

// readConfig 限量读取配置文件，多读一个字节以便识别文件是否超出上限。
func readConfig(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, config.MaxFileBytes+1))
}

// apiError 按公共接口约定构造带状态码和说明的错误。
func apiError(code contract.StatusCode, format string, args ...any) error {
	return &contract.APIError{StatusCode: code, Msg: fmt.Sprintf(format, args...)}
}

// Init 按 V0.6 §13.1 完成一次配置注册。只有解析和跨应用校验均成功时才发布。
func (r *Runtime) Init(path string) error {
	r.mu.Lock()
	// 按 §13.1 先登记初始化状态，防止并发请求访问尚未发布的配置。
	previous := r.stage
	if previous != uninitialized && previous != ready {
		r.mu.Unlock()
		return apiError(contract.ErrInvalidState, "initialization is unavailable while initializing, running or closed")
	}
	r.stage = initializing
	r.active.Add(1)
	r.mu.Unlock()
	defer r.active.Done()
	defer func() {
		r.mu.Lock()
		if r.stage == initializing {
			r.stage = previous
		}
		r.mu.Unlock()
	}()

	// 将文件读取和校验放在锁外，避免持锁执行文件操作。
	if strings.TrimSpace(path) == "" || strings.ContainsRune(path, 0) {
		return apiError(contract.ErrInvalidArgument, "app.json path is empty or invalid")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return apiError(contract.ErrInvalidArgument, "cannot normalize app.json path: %v", err)
	}
	if err := r.configGate.checkPath(abs); err != nil {
		return apiError(contract.ErrInvalidConfig, "%v", err)
	}
	body, err := r.readConfig(abs)
	if err != nil {
		return apiError(contract.ErrConfigRead, "read %q: %v", abs, err)
	}
	parse := config.Parse
	if r.configGate.expected != nil {
		parse = config.ParseV07
	}
	app, err := parse(body)
	if err != nil {
		return apiError(contract.ErrInvalidConfig, "%q: %v", abs, err)
	}

	r.mu.Lock()
	// 重新获取锁后确认运行时仍可注册配置。
	if r.stage == closed {
		r.mu.Unlock()
		return apiError(contract.ErrInvalidState, "runtime closed during initialization")
	}
	if err := r.validateApp(app); err != nil {
		r.mu.Unlock()
		return apiError(contract.ErrInvalidConfig, "%q: %v", abs, err)
	}
	r.mu.Unlock()

	if probe, ok := r.router.probe.(interface {
		Warm(context.Context, *sync.WaitGroup, string)
	}); ok {
		var networkInterface string
		for _, fn := range app.Functions {
			if fn.Resource.NetworkMbps != 0 {
				networkInterface = app.Domain.NetworkInterface
				break
			}
		}
		probe.Warm(r.router.ctx, &r.samplers, networkInterface)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stage == closed {
		return apiError(contract.ErrInvalidState, "runtime closed during initialization")
	}
	if err := r.configGate.commit(abs, app, r.apps); err != nil {
		return apiError(contract.ErrInvalidConfig, "%v", err)
	}
	r.apps[app.Name] = app
	r.delay = app.Delay
	r.stage = ready
	if r.local != nil && !r.localStarted && r.configGate.isReady() {
		r.localStarted = true
		r.local.start(r.configGate.digest)
	}
	return nil
}

// validateApp checks process-wide constraints with the runtime mutex held.
func (r *Runtime) validateApp(app *config.App) error {
	if r.apps[app.Name] != nil {
		return fmt.Errorf("app_name: duplicate App")
	}
	if len(r.apps) != 0 && r.delay != app.Delay {
		return fmt.Errorf("scheduler.delay_queue: differs from the process configuration")
	}
	return nil
}

// beginNotify 按 V0.6 §13.1 核对状态、通知参数和数据桶归属，首条有效通知将运行时切换为运行状态。
func (r *Runtime) beginNotify(event contract.DataReadyEvent, source contract.FunctionIdentity) (*config.App, []config.Rule, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if (r.stage != ready && r.stage != running) || !r.configGate.isReady() {
		return nil, nil, apiError(contract.ErrNotInitialized, "runtime is not ready to receive events")
	}
	if event.AppName == "" || strings.TrimSpace(event.Bucket) == "" || event.Key == "" || event.SessionID == "" || event.DataAddr == "" {
		return nil, nil, apiError(contract.ErrInvalidArgument, "event requires app_name, bucket, key, session_id and a nonempty data_addr token")
	}
	app := r.apps[event.AppName]
	if app == nil {
		return nil, nil, apiError(contract.ErrInvalidArgument, "app_name is not registered")
	}
	if source != (contract.FunctionIdentity{}) {
		if _, ok := app.Functions[source]; !ok {
			return nil, nil, apiError(contract.ErrInvalidArgument, "source app_name, so_name and func_name must identify a function in the event App")
		}
	}
	r.stage = running
	r.active.Add(1)
	return app, app.Buckets[event.Bucket], nil
}

// Notify tries DIRECT first, then exact BY_NAME matches, then IMMEDIATE fallback.
func (r *Runtime) Notify(event contract.DataReadyEvent, source contract.FunctionIdentity) error {
	app, rules, err := r.beginNotify(event, source)
	if err != nil {
		return err
	}
	defer r.active.Done()

	var sessionID string
	dispatch := func(action config.Action, path, rule string) error {
		if sessionID == "" {
			sessionID = strings.Clone(event.SessionID)
		}
		taskID, err := r.nextTaskID()
		if err != nil {
			return apiError(contract.ErrInternal, "generate TaskID: %v", err)
		}
		fn := action.Function
		task := contract.TaskInvocation{
			TaskID: taskID, AppName: app.Name, FuncName: fn.FuncName, SOName: fn.SOName,
			DataAddr: event.DataAddr, SessionID: sessionID,
		}
		if r.local != nil {
			reason := r.router.admitCrossProcess(r.router.ctx, task, fn, app.Domain)
			switch reason {
			case "":
				return nil
			case "POOL_ERROR":
				r.router.log.Error(reason, "task_id", task.TaskID, "so_name", task.SOName, "func_name", task.FuncName)
				return nil
			default:
				return r.local.forward(task)
			}
		}
		r.router.submit(task, fn, app.Domain, app.Delay, taskLogFields{
			bucket: event.Bucket, key: event.Key, sourceSO: source.SOName,
			sourceFunc: source.FuncName, route: path, trigger: rule,
		})
		return nil
	}
	if actions := app.Direct[source]; len(actions) != 0 {
		for _, action := range actions {
			if err := dispatch(action, "DIRECT", ""); err != nil {
				return err
			}
		}
		return nil
	}
	matchedByName := false
	for _, rule := range rules {
		if rule.Key == event.Key {
			if err := dispatch(rule.Action, "TRIGGER", rule.Name); err != nil {
				return err
			}
			matchedByName = true
		}
	}
	if matchedByName {
		return nil
	}
	for _, rule := range rules {
		if rule.Key == "" {
			if err := dispatch(rule.Action, "TRIGGER", rule.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close 按 V0.6 §14.6 停止接收通知、取消内部调度并等待活动请求结束。任务池及 SDK 由集成方关闭。
func (r *Runtime) Close() {
	timeout := 5 * time.Second
	if r.local != nil && r.local.cfg.ShutdownTimeoutMS <= uint64(math.MaxInt64/time.Millisecond) {
		timeout = time.Duration(r.local.cfg.ShutdownTimeoutMS) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = r.CloseContext(ctx)
}

func (r *Runtime) CloseContext(ctx context.Context) error {
	r.mu.Lock()
	r.stage = closed
	r.mu.Unlock()
	r.router.close()
	r.active.Wait()
	var err error
	if r.local != nil {
		err = r.local.close(ctx)
	}
	r.samplers.Wait()
	return err
}
