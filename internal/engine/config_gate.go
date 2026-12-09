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

func newAppConfigGate(paths []string) *appConfigGate {
	g := &appConfigGate{}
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

func (g *appConfigGate) commit(path string, app *config.App, existing map[string]*config.App) error {
	if err := g.checkPath(path); err != nil {
		return err
	}
	if g.expected == nil {
		return nil
	}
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

func (g *appConfigGate) isReady() bool {
	return g.err == nil && (g.expected == nil || (g.loaded == len(g.expected) && g.digest != ""))
}

// ConfigDigest returns the immutable registered configuration digest for Node
// registration. It is unavailable until every manifest entry has initialized.
func (r *Runtime) ConfigDigest() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.configGate.isReady() || r.configGate.digest == "" || (r.stage != ready && r.stage != running) {
		return "", apiError(contract.ErrNotInitialized, "deployment configuration is not ready")
	}
	return r.configGate.digest, nil
}
