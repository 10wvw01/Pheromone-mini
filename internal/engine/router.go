package engine

import (
	"context"
	"log/slog"
	"reflect"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/resource"
)

type taskLogFields struct {
	bucket, key, sourceSO, sourceFunc string
	route, trigger                    string
}

type router struct {
	pool              contract.TaskPool
	probe             resource.Probe
	log               *slog.Logger
	checkUnboundLevel bool
	ctx               context.Context
	cancel            context.CancelFunc
}

func newRouter(d Dependencies) *router {
	ctx, cancel := context.WithCancel(context.Background())
	return &router{
		pool: d.Pool, probe: d.Probe, log: d.Logger, checkUnboundLevel: canCheckUnboundLevel(d.Logger.Handler()),
		ctx: ctx, cancel: cancel,
	}
}

// A handler may apply a different filter after the task fields are bound.
func canCheckUnboundLevel(handler slog.Handler) bool {
	switch handler.(type) {
	case *slog.TextHandler, *slog.JSONHandler:
		return true
	}
	typ := reflect.TypeOf(handler)
	return typ != nil && typ.Kind() == reflect.Pointer && typ.Elem().PkgPath() == "log/slog" && typ.Elem().Name() == "defaultHandler"
}

func (r *router) submit(task contract.TaskInvocation, function contract.FunctionInfo, domain config.Domain,
	fields taskLogFields, local *localScheduler,
) error {
	if local != nil && local.cfg.Cgroup.Mode == "NODE_MANAGED" && local.infoSnapshot().ProcessID == "" {
		return apiError(contract.ErrNodeNotReady, "NODE_NOT_READY task_id=%s", task.TaskID)
	}
	reason, dimension, snapshot, err := r.admit(r.ctx, task, function, domain)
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
	return local.forward(task)
}

func (r *router) logTask(task contract.TaskInvocation, f taskLogFields, level slog.Level, message string, args ...any) {
	if r.checkUnboundLevel && !r.log.Enabled(r.ctx, level) {
		return
	}
	r.log.With("app_name", task.AppName, "bucket", f.bucket, "key", f.key,
		"source_so_name", f.sourceSO, "source_func_name", f.sourceFunc, "route_path", f.route,
		"trigger_name", f.trigger, "so_name", task.SOName, "func_name", task.FuncName,
		"session_id", task.SessionID, "task_id", task.TaskID).Log(r.ctx, level, message, args...)
}

func (r *router) admit(ctx context.Context, task contract.TaskInvocation, fn contract.FunctionInfo, domain config.Domain) (string, string, resource.Snapshot, error) {
	snapshot, err := r.probe.Read(ctx, domain, fn)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return "RESOURCE_PROBE_FAILED", "", snapshot, err
	}
	dimension, err := resource.Evaluate(fn.Resource, snapshot)
	if err != nil {
		return "RESOURCE_PROBE_FAILED", "", snapshot, err
	}
	if dimension != "" {
		return "RESOURCE_INSUFFICIENT", dimension, snapshot, nil
	}
	switch r.pool.TryEnqueue(task) {
	case contract.EnqueueAccepted:
		return "TASK_ACCEPTED", "", snapshot, nil
	case contract.EnqueueNoCapacity:
		return "POOL_NO_CAPACITY", "", snapshot, nil
	default:
		return "POOL_ERROR", "", snapshot, nil
	}
}
