// Package wiring 保存进程共用的触发运行时。
package wiring

import (
	"errors"
	"os"
	"sync/atomic"

	"triggerEngine/internal/config"
	"triggerEngine/internal/engine"
)

var instance atomic.Pointer[engine.Runtime]

// Install 为内部测试安装替身运行时。须在首次公共 API 调用前执行。
// 参数：r 为指向 engine.Runtime 的引用。
// 返回：操作失败原因，成功时为 nil。
func Install(r *engine.Runtime) error {
	if r == nil || !instance.CompareAndSwap(nil, r) {
		return errors.New("scheduler runtime already initialized or missing")
	}
	return nil
}

// Instance 获取 V0.6 §13.1 所述的进程级运行时，必要时建立默认实例。
// 返回：指向 engine.Runtime 的引用。
func Instance() *engine.Runtime {
	if r := instance.Load(); r != nil {
		return r
	}
	var deps engine.Dependencies
	if path, present := os.LookupEnv("PHEROMONE_NODE_CONFIG"); present {
		cfg, err := config.LoadNodeSchedulerConfig(path)
		deps.ConfigError = err
		deps.AppConfigPaths = cfg.AppConfigPaths
		deps.NodeConfig = &cfg
	}
	r := engine.New(deps)
	if instance.CompareAndSwap(nil, r) {
		return r
	}
	// 并发注册成功时关闭本次创建的备用实例。
	r.Close()
	return instance.Load()
}
