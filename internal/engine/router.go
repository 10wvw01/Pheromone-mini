package engine

import (
	"context"
	"log/slog"
	"reflect"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/resource"
)

type taskLogFields struct {
	bucket, key, sourceSO, sourceFunc string
	route, trigger                    string
}

type router struct {
	pool              contract.TaskPool
	probe             resource.Probe
	sourceSnapshot    func(contract.TaskInvocation) (resource.Snapshot, bool)
	log               *slog.Logger
	checkUnboundLevel bool
	ctx               context.Context
	cancel            context.CancelFunc
}

// newRouter 构造任务路由器。
// 参数：d 为Dependencies 值。
// 返回：指向 router 的引用。
func newRouter(d Dependencies) *router {
	ctx, cancel := context.WithCancel(context.Background())
	return &router{
		pool: d.Pool, probe: d.Probe, sourceSnapshot: d.SourceSnapshot, log: d.Logger, checkUnboundLevel: canCheckUnboundLevel(d.Logger.Handler()),
		ctx: ctx, cancel: cancel,
	}
}

// A handler may apply a different filter after the task fields are bound.
// canCheckUnboundLevel 判断无绑定目标的任务能否在本地完成资源检查。
// 参数：handler 为slog.Handler 值。
// 返回：日志处理器支持检查未绑定属性时的日志级别则为 true。
func canCheckUnboundLevel(handler slog.Handler) bool {
	switch handler.(type) {
	case *slog.TextHandler, *slog.JSONHandler:
		return true
	}
	typ := reflect.TypeOf(handler)
	return typ != nil && typ.Kind() == reflect.Pointer && typ.Elem().PkgPath() == "log/slog" && typ.Elem().Name() == "defaultHandler"
}

// submit 选择本地入池或跨进程转发路径。
// 参数：task 为待处理的任务调用；function 为含资源要求的函数定义；domain 为决定资源采样范围的配置域；fields 为taskLogFields 值；local 为指向 localScheduler 的引用。
// 返回：操作失败原因，成功时为 nil。
func (r *router) submit(task contract.TaskInvocation, function contract.FunctionInfo, domain config.Domain,
	fields taskLogFields, local *localScheduler,
) error {
	if local != nil && local.cfg.Cgroup.Mode == "NODE_MANAGED" && local.infoSnapshot().ProcessID == "" {
		return apiError(contract.ErrNodeNotReady, "NODE_NOT_READY task_id=%s", task.TaskID)
	}
	ipc.Trace(r.log, "Trigger matched", "task_id", task.TaskID, "session_id", task.SessionID, "data_addr", task.DataAddr,
		"app_name", task.AppName, "func_name", task.FuncName, "so_name", task.SOName, "bucket", fields.bucket,
		"key", fields.key, "trigger_name", fields.trigger, "route_path", fields.route, "source_so_name", fields.sourceSO,
		"source_func_name", fields.sourceFunc)
	reason, dimension, snapshot, err := r.admit(r.ctx, task, function, domain, "source")
	// 本地资源读取失败、资源不足或任务池已满时，交给跨进程调度尝试。
	var forwardErr error
	if local != nil && (reason == "RESOURCE_PROBE_FAILED" || reason == "RESOURCE_INSUFFICIENT" || reason == "POOL_NO_CAPACITY") {
		record := perftrace.Task(task)
		record.Reason, record.Result = reason, dimension
		perftrace.Mark("T07", record)
		forwardErr = local.forward(task)
	}
	switch reason {
	case "TASK_ACCEPTED":
		r.logTask(task, fields, slog.LevelDebug, reason, "pool_result", contract.EnqueueAccepted)
		return nil
	case "POOL_ERROR":
		r.logTask(task, fields, slog.LevelError, reason, "pool_result", contract.EnqueueError)
		return nil
	case "RESOURCE_PROBE_FAILED":
		r.logTask(task, fields, slog.LevelInfo, reason, "probe_failure_reason", resource.Reason(err), "error", err)
	case "RESOURCE_INSUFFICIENT":
		r.logTask(task, fields, slog.LevelInfo, reason, "dimension", dimension, "cpu_available", snapshot.CPUAvailable,
			"memory_available", snapshot.MemoryAvailable, "sample_time", snapshot.SampleTime, "source", snapshot.Source,
			"disk_available", snapshot.DiskAvailable, "network_available", snapshot.NetworkAvailable, "resource_request", function.Resource)
	case "POOL_NO_CAPACITY":
		r.logTask(task, fields, slog.LevelInfo, reason, "pool_result", contract.EnqueueNoCapacity)
	}
	if local == nil {
		return apiError(contract.ErrNodeNotReady, "NODE_NOT_READY task_id=%s", task.TaskID)
	}
	return forwardErr
}

// logTask 记录任务路由结果和上下文。
// 参数：task 为待处理的任务调用；f 为模糊测试上下文；level 为slog.Level 值；message 为用于诊断的文字说明；args 为按调用顺序提供的一组 any。
func (r *router) logTask(task contract.TaskInvocation, f taskLogFields, level slog.Level, message string, args ...any) {
	if r.checkUnboundLevel && !r.log.Enabled(r.ctx, level) {
		return
	}
	r.log.With("app_name", task.AppName, "bucket", f.bucket, "key", f.key,
		"source_so_name", f.sourceSO, "source_func_name", f.sourceFunc, "route_path", f.route,
		"trigger_name", f.trigger, "so_name", task.SOName, "func_name", task.FuncName,
		"session_id", task.SessionID, "task_id", task.TaskID).Log(r.ctx, level, message, args...)
}

// admit 按资源条件和池容量受理本地任务。
// 参数：ctx 为控制等待、取消和截止时间的上下文；task 为待处理的任务调用；fn 为含资源要求的函数定义；domain 为决定资源采样范围的配置域；role 为产生日志或处理调用的进程角色。
// 返回：受理原因码、资源不足维度、判断时使用的资源快照及探测错误。
func (r *router) admit(ctx context.Context, task contract.TaskInvocation, fn contract.FunctionInfo, domain config.Domain, role string) (string, string, resource.Snapshot, error) {
	record := perftrace.Task(task)
	record.Operation = role
	// 采集函数所需的资源快照；细分跟踪启用时将采样记录关联到当前任务。
	probeCtx := ctx
	if perftrace.Detailed() {
		probeCtx = context.WithValue(ctx, perftrace.ScopeKey, record)
	}
	perftrace.Detail("D02.start", record)
	var snapshot resource.Snapshot
	var err error
	var injected bool
	if role == "source" && r.sourceSnapshot != nil {
		snapshot, injected = r.sourceSnapshot(task)
	}
	if !injected {
		snapshot, err = r.probe.Read(probeCtx, domain, fn)
	}
	perftrace.Detail("D02.end", record)
	if err == nil {
		err = ctx.Err()
	}
	dimension := ""
	if err == nil {
		perftrace.Detail("D02.evaluate_start", record)
		dimension, err = resource.Evaluate(fn.Resource, snapshot)
	}
	admittedAt := perftrace.Now()
	record.Reason, record.Value, record.Number = dimension, snapshot.SampledAtMonotonicRawNS, snapshot.CPUAvailable
	if err != nil {
		record.Result = "probe_error"
	} else if dimension != "" {
		record.Result = "insufficient"
	} else {
		record.Result = "passed"
	}
	stage := "T06"
	if role == "target" {
		stage = "T20"
	}
	perftrace.Save(admittedAt, stage, record)
	perftrace.Detail("D02.evaluate_end", record)
	ipc.Trace(r.log, "Resource admission", "role", role, "task_id", task.TaskID, "session_id", task.SessionID,
		"func_name", task.FuncName, "data_addr", task.DataAddr, "passed", err == nil && dimension == "", "dimension", dimension, "error", err,
		"cpu_limit", snapshot.CPULimit, "cpu_used", snapshot.CPUUsed, "cpu_available", snapshot.CPUAvailable,
		"memory_available", snapshot.MemoryAvailable, "sampled_at_monotonic_raw_ns", snapshot.SampledAtMonotonicRawNS,
		"cpu_domains", snapshot.CPUResourceDomainIDs, "memory_domains", snapshot.MemoryResourceDomainIDs, "cgroup", snapshot.CgroupPath)
	if err != nil {
		return "RESOURCE_PROBE_FAILED", "", snapshot, err
	}
	if dimension != "" {
		return "RESOURCE_INSUFFICIENT", dimension, snapshot, nil
	}
	perftrace.Detail("D03.enter", record)
	// 资源条件通过后才尝试入池，入池结果可能反映与资源判断独立的容量限制。
	result := r.pool.TryEnqueue(task)
	record.Value = uint64(result)
	perftrace.Detail("D03.return", record)
	switch result {
	case contract.EnqueueAccepted:
		return "TASK_ACCEPTED", "", snapshot, nil
	case contract.EnqueueNoCapacity:
		return "POOL_NO_CAPACITY", "", snapshot, nil
	default:
		return "POOL_ERROR", "", snapshot, nil
	}
}
