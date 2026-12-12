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
	"triggerEngine/internal/perftrace"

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
	Pool  contract.TaskPool
	Probe resource.Probe
	// SourceSnapshot optionally supplies a fixture snapshot for a source invocation.
	SourceSnapshot func(contract.TaskInvocation) (resource.Snapshot, bool)
	Clock          timing.Clock
	Logger         *slog.Logger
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
// 参数：d 为Dependencies 值。
// 返回：指向 Runtime 的引用。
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
// 参数：path 为要访问的文件或套接字路径。
// 返回：该函数处理的字节数据；操作失败原因，成功时为 nil。
func readConfig(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, config.MaxFileBytes+1))
}

// apiError 按公共接口约定构造带状态码和说明的错误。
// 参数：code 为机器可读的错误状态码；format 为该操作生成或使用的文本；args 为按调用顺序提供的一组 any。
// 返回：操作失败原因，成功时为 nil。
func apiError(code contract.StatusCode, format string, args ...any) error {
	return &contract.APIError{StatusCode: code, Msg: fmt.Sprintf(format, args...)}
}

// Init 按 V0.6 §13.1 完成一次配置注册。只有解析和跨应用校验均成功时才发布。
// 参数：path 为要访问的文件或套接字路径。
// 返回：操作失败原因，成功时为 nil。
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
	app, err := config.Parse(body)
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

	if r.local == nil || r.local.cfg.Cgroup.Mode != "NODE_MANAGED" {
		r.warmProbe(app)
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
	r.stage = ready
	if r.local != nil && !r.localStarted && r.configGate.isReady() {
		r.localStarted = true
		r.local.start(r.configGate.digest)
	}
	return nil
}

// warmProbe 预热应用声明的资源探测。
// 参数：app 为已解析的应用配置和匹配索引。
func (r *Runtime) warmProbe(app *config.App) {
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
}

// validateApp checks process-wide constraints with the runtime mutex held.
// validateApp 检查应用是否符合运行时约束。
// 参数：app 为已解析的应用配置和匹配索引。
// 返回：操作失败原因，成功时为 nil。
func (r *Runtime) validateApp(app *config.App) error {
	if r.apps[app.Name] != nil {
		return fmt.Errorf("app_name: duplicate App")
	}
	return nil
}

// beginNotify 按 V0.6 §13.1 核对状态、通知参数和数据桶归属，首条有效通知将运行时切换为运行状态。
// 参数：event 为待匹配的就绪事件，含应用、桶、键、会话和数据地址；source 为生产数据的函数身份，外部 Actor 使用零值。
// 返回：应用配置、数据桶触发规则及通知校验错误。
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
	// 通过校验后再打开运行阶段，并把本次通知计入关闭时等待的在途工作。
	r.stage = running
	r.active.Add(1)
	return app, app.Buckets[event.Bucket], nil
}

// Notify tries DIRECT first, then exact BY_NAME matches, then IMMEDIATE fallback.
// Notify 把数据就绪事件匹配成任务并提交调度。
// 参数：event 为待匹配的就绪事件，含应用、桶、键、会话和数据地址；source 为生产数据的函数身份，外部 Actor 使用零值。
// 返回：操作失败原因，成功时为 nil。
func (r *Runtime) Notify(event contract.DataReadyEvent, source contract.FunctionIdentity) error {
	app, rules, err := r.beginNotify(event, source)
	if err != nil {
		return err
	}
	defer r.active.Done()

	// 为一次通知构造任务提交逻辑；多个匹配共享同一份会话字符串。
	var sessionID string
	dispatch := func(action config.Action, path, rule string) error {
		match := perftrace.Event(event)
		match.Func, match.SO = action.Function.FuncName, action.Function.SOName
		perftrace.Mark("T04", match)
		if sessionID == "" {
			sessionID = strings.Clone(event.SessionID)
		}
		perftrace.Detail("task_id.start", match)
		taskID, err := r.nextTaskID()
		match.TaskID = taskID
		perftrace.Detail("task_id.end", match)
		if err != nil {
			return apiError(contract.ErrInternal, "generate TaskID: %v", err)
		}
		fn := action.Function
		task := contract.TaskInvocation{
			TaskID: taskID, AppName: app.Name, FuncName: fn.FuncName, SOName: fn.SOName,
			DataAddr: event.DataAddr, SessionID: sessionID,
		}
		perftrace.Mark("T05", perftrace.Task(task))
		return r.router.submit(task, fn, app.Domain, taskLogFields{
			bucket: event.Bucket, key: event.Key, sourceSO: source.SOName,
			sourceFunc: source.FuncName, route: path, trigger: rule,
		}, r.local)
	}
	// 直接依赖优先，命中时派发其全部目标，随后结束本次匹配。
	if actions := app.Direct[source]; len(actions) != 0 {
		for _, action := range actions {
			if err := dispatch(action, "DIRECT", ""); err != nil {
				return err
			}
		}
		return nil
	}
	// 只比较数据桶内的精确键，允许同一个键命中多个规则。
	matchedByName := false
	for _, rule := range rules {
		if rule.Key == event.Key {
			if err := dispatch(rule.Action, "TRIGGER", rule.Name); err != nil {
				return err
			}
			matchedByName = true
		}
	}
	// 精确键没有命中时才派发无键的即时规则。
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

// CloseContext 关闭运行时并通过上下文限制等待。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：操作失败原因，成功时为 nil。
func (r *Runtime) CloseContext(ctx context.Context) error {
	r.mu.Lock()
	r.stage = closed
	r.mu.Unlock()
	// 先取消路由，再等在途通知退出，随后关闭业务进程侧调度和采样。
	r.router.cancel()
	r.active.Wait()
	var err error
	if r.local != nil {
		err = r.local.close(ctx)
	}
	r.samplers.Wait()
	return err
}
