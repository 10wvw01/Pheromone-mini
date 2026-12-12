package engine

import (
	"fmt"
	"path/filepath"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
)

// appConfigGate is mutated only by the serialized Runtime.Init path.
// Readiness and digest are published under the Runtime mutex.
type appConfigGate struct {
	expected map[string]bool
	loaded   int
	digest   string
	err      error
}

// newAppConfigGate 构造部署应用配置的初始化门闩。
// 参数：paths 为待处理的路径列表。
// 返回：指向 appConfigGate 的引用。
func newAppConfigGate(paths []string) *appConfigGate {
	g := &appConfigGate{}
	// 缺少路径清单时使用单进程初始化语义；显式部署清单必须至少有一个应用。
	if paths == nil {
		return g
	}
	g.expected = make(map[string]bool, len(paths))
	if len(paths) == 0 {
		g.err = fmt.Errorf("deployment manifest has no app_config_paths")
		return g
	}
	for _, p := range paths {
		if p == "" {
			g.err = fmt.Errorf("deployment manifest contains an empty app path")
			return g
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			g.err = err
			return g
		}
		if _, exists := g.expected[abs]; exists {
			g.err = fmt.Errorf("duplicate deployment app path %q", abs)
			return g
		}
		g.expected[abs] = false
	}
	return g
}

// checkPath 检查配置路径是否属于当前部署。
// 参数：path 为要访问的文件或套接字路径。
// 返回：操作失败原因，成功时为 nil。
func (g *appConfigGate) checkPath(path string) error {
	if g.err != nil {
		return g.err
	}
	if g.expected == nil {
		return nil
	}
	loaded, ok := g.expected[path]
	if !ok {
		return fmt.Errorf("app path %q is not in deployment manifest", path)
	}
	if loaded {
		return fmt.Errorf("app path %q is already initialized", path)
	}
	return nil
}

// commit 登记已完成初始化的配置。
// 参数：path 为要访问的文件或套接字路径；app 为已解析的应用配置和匹配索引；existing 为map[string]*config.App 值。
// 返回：操作失败原因，成功时为 nil。
func (g *appConfigGate) commit(path string, app *config.App, existing map[string]*config.App) error {
	if err := g.checkPath(path); err != nil {
		return err
	}
	if g.expected == nil {
		return nil
	}
	// 最后一个应用登记时一次性计算完整摘要，后续注册以这份摘要校验配置一致性。
	if g.loaded+1 == len(g.expected) {
		apps := make([]*config.App, 0, len(existing)+1)
		for _, a := range existing {
			apps = append(apps, a)
		}
		apps = append(apps, app)
		digest, err := config.DigestApps(apps)
		if err != nil {
			return fmt.Errorf("compute ConfigDigest: %w", err)
		}
		g.digest = digest
	}
	g.expected[path] = true
	g.loaded++
	return nil
}

// isReady 判断部署所需的配置是否都已就绪。
// 返回：预期的部署应用都已登记时为 true。
func (g *appConfigGate) isReady() bool {
	return g.err == nil && (g.expected == nil || (g.loaded == len(g.expected) && g.digest != ""))
}

// ConfigDigest returns the immutable registered configuration digest for Node
// registration. It is unavailable until every manifest entry has initialized.
// ConfigDigest 取得应用配置门闩记录的摘要。
// 返回：部署应用配置摘要，或运行时尚未就绪的错误。
func (r *Runtime) ConfigDigest() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.configGate.isReady() || r.configGate.digest == "" || (r.stage != ready && r.stage != running) {
		return "", apiError(contract.ErrNotInitialized, "deployment configuration is not ready")
	}
	return r.configGate.digest, nil
}
