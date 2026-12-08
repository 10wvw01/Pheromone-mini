// Package engine 管理应用配置的注册与任务调度。
package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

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

	readConfig func(string) ([]byte, error)
	router     *router
	dispatch   NodeDispatch
	encodeRef  DataRefEncoder
}

// Dependencies 支持内部配置与测试替换。Pool 省略时使用进程级下游。
// NodeDispatch routes a matched Task in node mode; matching stays in Runtime.
type NodeDispatch func(contract.TaskInvocation, string, contract.FunctionInfo, config.Domain) error

// DataRefEncoder belongs to the Data SDK adapter. Scheduler must not interpret DataAddr.
type DataRefEncoder func(contract.DataReadyEvent) (string, error)

type Dependencies struct {
	NodeDispatch NodeDispatch
	EncodeRef    DataRefEncoder
	Pool         contract.TaskPool
	Probe        resource.Probe
	Clock        timing.Clock
	Logger       *slog.Logger
	DelayLimit   int
	// ReadConfig 可由集成方提供，用于读取指定路径的配置。
	ReadConfig func(string) ([]byte, error)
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
	return &Runtime{
		apps: make(map[string]*config.App), readConfig: d.ReadConfig,
		router: newRouter(d), dispatch: d.NodeDispatch, encodeRef: d.EncodeRef,
	}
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

	if probe, ok := r.router.probe.(interface {
		Warm(context.Context, *sync.WaitGroup, string)
	}); ok {
		var networkInterface string
		for _, fn := range app.Functions {
			if r.dispatch == nil && fn.Resource.NetworkMbps != 0 {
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
	r.apps[app.Name] = app
	r.delay = app.Delay
	r.stage = ready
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
	if r.stage != ready && r.stage != running {
		return nil, nil, apiError(contract.ErrNotInitialized, "runtime is not ready to receive events")
	}
	if event.AppName == "" || strings.TrimSpace(event.Bucket) == "" || event.Key == "" || event.SessionID == "" || event.DataAddr == nil {
		return nil, nil, apiError(contract.ErrInvalidArgument, "event requires app_name, bucket, key, session_id and a non-nil data address")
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
	var dispatchErrors []error
	var dataRef string
	var encodeErr error
	var encoded bool
	dispatch := func(action config.Action, path, rule string) {
		if sessionID == "" {
			sessionID = strings.Clone(event.SessionID)
		}
		fn := action.Function
		task := contract.TaskInvocation{
			AppName: app.Name, FuncName: fn.FuncName, SOName: fn.SOName,
			DataAddr: event.DataAddr, SessionID: sessionID,
		}
		if r.dispatch != nil {
			if !encoded {
				encoded = true
				if r.encodeRef == nil {
					encodeErr = errors.New("Data SDK reference adapter required")
				} else {
					dataRef, encodeErr = r.encodeRef(event)
					if encodeErr == nil && dataRef == "" {
						encodeErr = errors.New("empty Data SDK reference")
					}
				}
			}
			if encodeErr != nil {
				dispatchErrors = append(dispatchErrors, apiError(contract.ErrInvalidArgument, "Data SDK reference: %v", encodeErr))
				return
			}
			if err := r.dispatch(task, dataRef, fn, app.Domain); err != nil {
				detail := &contract.APIError{StatusCode: contract.ErrInternal, Msg: fmt.Sprintf("%s/%s: %v", fn.SOName, fn.FuncName, err)}
				var failure *contract.DispatchError
				if errors.As(err, &failure) {
					detail.TaskID, detail.Stage, detail.QueueID = failure.TaskID, failure.Stage, failure.QueueID
				}
				dispatchErrors = append(dispatchErrors, detail)
			}
			return
		}
		r.router.submit(task, fn, app.Domain, app.Delay, taskLogFields{
			bucket: event.Bucket, key: event.Key, sourceSO: source.SOName,
			sourceFunc: source.FuncName, route: path, trigger: rule,
		})
	}
	if actions := app.Direct[source]; len(actions) != 0 {
		for _, action := range actions {
			dispatch(action, "DIRECT", "")
		}
		return errors.Join(dispatchErrors...)
	}
	matchedByName := false
	for _, rule := range rules {
		if rule.Key == event.Key {
			dispatch(rule.Action, "TRIGGER", rule.Name)
			matchedByName = true
		}
	}
	if matchedByName {
		return errors.Join(dispatchErrors...)
	}
	for _, rule := range rules {
		if rule.Key == "" {
			dispatch(rule.Action, "TRIGGER", rule.Name)
		}
	}
	return errors.Join(dispatchErrors...)
}

// Close 按 V0.6 §14.6 停止接收通知、取消内部调度并等待活动请求结束。任务池及 SDK 由集成方关闭。
func (r *Runtime) Close() {
	r.mu.Lock()
	r.stage = closed
	r.mu.Unlock()
	r.router.close()
	r.active.Wait()
	r.samplers.Wait()
}

// Seal finishes app registration before a Local Scheduler announces readiness.
func (r *Runtime) Seal() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stage != ready && r.stage != running {
		return apiError(contract.ErrInvalidState, "at least one App must be initialized before starting node mode")
	}
	r.stage = running
	return nil
}

// LookupTask resolves a remote task against this process's own App registry.
// The source's resource claims cannot override the locally registered function.
func (r *Runtime) LookupTask(t contract.TaskEnvelope) (contract.FunctionInfo, config.Domain, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	app := r.apps[t.AppName]
	if r.stage != running || app == nil {
		return contract.FunctionInfo{}, config.Domain{}, errors.New("target App not ready")
	}
	fn, ok := app.Functions[contract.FunctionIdentity{AppName: t.AppName, SOName: t.SOName, FuncName: t.FuncName}]
	if !ok || fn.Resource != t.Resource {
		return contract.FunctionInfo{}, config.Domain{}, errors.New("target function or resource configuration mismatch")
	}
	return fn.FunctionInfo, app.Domain, nil
}
